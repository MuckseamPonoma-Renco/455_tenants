const multiple = "Bldg w/ Multiple Devices";
const anonymous = "Yes, I want to stay anonymous";
const submitButton = () => named("Complete and Submit");
function weatherLabel() {
  return textOf(find('label[for="n311_priority"]'));
}
async function next(current, target) {
  if (step() !== creation(current)) throw Error("NYC311 changed steps.");
  await press(() => named("Next"), "Next");
  await waitFor(() => step() === creation(target), target, 20000);
}
async function what(form) {
  const combo = '[role="combobox"][aria-owns="listbox-n311_additionaldetailsid"]';
  async function choose(selector, list, value) {
    const control = await waitFor(() => find(selector), "complaint choices");
    const option = () =>
      find(list + ' [role="option"] .multiselect__option', value) ||
      find(list + ' [role="option"]', value);
    control.focus();
    await sleep(30);
    if (!option()) await press(() => control, "complaint choices");
    await press(option, value);
  }
  await choose(combo, "#listbox-n311_additionaldetailsid", multiple);
  const weather = weatherLabel();
  if (weather) {
    if (
      !/^Is this report related to the severe weather on \d{1,2}\/\d{1,2}\/\d{4}\?$/.test(
        weather,
      ) ||
      !form.allow_weather_unknown
    )
      throw Error("The city asks a question that needs more source evidence.");
    const priority = '[role="combobox"][aria-owns="listbox-n311_priority"]';
    await choose(priority, "#listbox-n311_priority", "No/Unknown");
    if (textOf(find(priority + " .multiselect__single")) !== "No/Unknown")
      throw Error("Check the weather answer.");
  }
  if (
    [...document.querySelectorAll('[role="combobox"]')].filter(visible).length !== (weather ? 2 : 1)
  )
    throw Error("NYC311 changed the complaint questions.");
  await dateControl(form.observed);
  const description = await waitFor(() => find("textarea"), "complaint description");
  enter(description, form.description);
  if (
    description.value !== form.description ||
    textOf(find(combo + " .multiselect__single")) !== multiple
  )
    throw Error("The city’s complaint details do not match the source.");
  return weather;
}
async function where(form) {
  const street = form.building.street_address.toUpperCase(),
    borough = form.building.borough.toUpperCase();
  const full = street + ", " + borough;
  await press(() => find("#SelectAddressWhere"), "address selector");
  const field = await waitFor(() => find("#address-search-box-input"), "address search");
  enter(field, street);
  field.dispatchEvent(new KeyboardEvent("keyup", { key: street.slice(-1), bubbles: true }));
  await press(
    () =>
      unique(
        [...document.querySelectorAll(".vue-address-search-results-item")].filter(
          (n) => visible(n) && textOf(n).toUpperCase() === full,
        ),
        "matching address",
      ),
    "matching address",
  );
  for (const [key, value] of [
    ["Street Address", street],
    ["Borough", borough],
    ["Zip", form.building.zip],
  ]) {
    if (sibling(key, "p").toUpperCase() !== value)
      throw Error("The address details shown by NYC311 do not match.");
  }
  await press(() => named("Select Address"), "Select Address");
  if (find("input.address-picker-input")?.value.toUpperCase() !== full)
    throw Error("Check the selected address.");
}
async function who() {
  const radio = await waitFor(
    () => find('input[type="radio"][name="n311_portalsubmitanonymous"][value="true"]'),
    "anonymous option",
  );
  if (textOf(radio.parentElement) !== anonymous) throw Error("The city’s privacy option changed.");
  radio.click();
  if (!radio.checked) throw Error("The city did not retain the privacy selection.");
}
function reviewFields(form, weather) {
  if (step() !== creation("review")) throw Error("NYC311 is no longer on Review.");
  const expected = {
    Problem: "Elevator",
    "Problem Detail": "Not Working",
    "Additional Details": multiple,
    Description: words(form.description),
    Address:
      form.building.street_address.toUpperCase() + ", " + form.building.borough.toUpperCase(),
    "Would you like to stay anonymous?": anonymous,
  };
  const weatherQuestions = [...document.querySelectorAll("label")].filter(
    (n) => visible(n) && /^Is this report related to the severe weather/.test(textOf(n)),
  );
  if (
    weatherQuestions.length !== (weather ? 1 : 0) ||
    (weather && textOf(weatherQuestions[0]) !== weather)
  )
    throw Error("The weather question changed on Review.");
  if (weather) expected[weather] = "No/Unknown";
  for (const [label, value] of Object.entries(expected)) {
    if (sibling(label, "span") !== value)
      throw Error("NYC311 Review has a different value for " + label + ".");
  }
  if (!sameObservedTime(sibling("Date/Time Observed", "span"), nyTime(form.observed)))
    throw Error("NYC311 Review has a different observation time.");
  if (!submitButton()) throw Error("NYC311’s final control is unavailable.");
}
function review(form, weather) {
  if (!signedIn()) throw Error("Sign in to your NYC311 account in this Safari tab.");
  reviewFields(form, weather);
}
function priorNumbers() {
  const text =
    textOf(document.body) +
    " " +
    [...document.querySelectorAll('a[href*="srnum="]')].map((a) => a.href).join(" ");
  return [...new Set([...text.matchAll(/\b311[- ]?(\d{8})\b/g)].map((m) => "311-" + m[1]))];
}
function cityReceipt(previous) {
  if (location.origin !== CITY || step() !== "/sr-summary") return null;
  const ids = new URL(location.href).searchParams.getAll("id");
  if (
    ids.length !== 1 ||
    !/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/i.test(ids[0]) ||
    !/[1-9a-f]/i.test(ids[0])
  )
    return null;
  const numbers = new Set(
    [
      ...textOf(document.body).matchAll(
        /\b(?:Service Request (?:Number|#)|SR (?:Number|#))\s*[:#-]?\s*311[- ]?(\d{8})\b/gi,
      ),
    ].map((m) => "311-" + m[1]),
  );
  for (const a of document.querySelectorAll("a[href]")) {
    if (!visible(a) || !/^View Details(?: or Subscribe for Updates)?$/i.test(textOf(a))) continue;
    const url = new URL(a.href);
    const values = url.searchParams.getAll("srnum");
    if (
      url.origin === CITY &&
      url.pathname.replace(/\/$/, "") === "/sr-details" &&
      values.length === 1 &&
      /^311-\d{8}$/.test(values[0])
    )
      numbers.add(values[0]);
  }
  if (numbers.size !== 1) return null;
  const [number] = numbers;
  return previous.includes(number) ? null : { number, summary_id: ids[0] };
}
