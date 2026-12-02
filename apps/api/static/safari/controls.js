const CITY = "https://portal.311.nyc.gov";
const ARTICLE = CITY + "/article/?kanumber=KA-02015";
const heading = "Elevator or Escalator Not Working or Defective";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const words = (value) =>
  String(value ?? "")
    .replace(/\s+/g, " ")
    .trim();
const textOf = (node) => words(node?.innerText ?? node?.textContent);
const visible = (node) =>
  Boolean(node?.getClientRects().length) && getComputedStyle(node).visibility !== "hidden";
const enabled = (node) =>
  visible(node) && !node.disabled && node.getAttribute("aria-disabled") !== "true";
function unique(nodes, label) {
  if (nodes.length > 1)
    throw Error("NYC311 showed more than one " + label + ". Check the city form.");
  return nodes[0] ?? null;
}
function find(selector, text, root = document) {
  return unique(
    [...root.querySelectorAll(selector)].filter(
      (n) => visible(n) && (text === undefined || textOf(n) === text),
    ),
    text ?? selector,
  );
}
function named(name, root = document) {
  return unique(
    [
      ...root.querySelectorAll('button,[role=button],input[type="button"],input[type="submit"]'),
    ].filter(
      (n) =>
        visible(n) &&
        (n.getAttribute("aria-label") || (n.tagName === "INPUT" ? n.value : textOf(n))) === name,
    ),
    name,
  );
}
async function waitFor(read, label, timeout = 15000) {
  const until = Date.now() + timeout;
  while (Date.now() < until) {
    const value = read();
    if (value) return value;
    await sleep(100);
  }
  throw Error("NYC311 did not show " + label + ". Keep the city tab open.");
}
async function press(read, label) {
  const button = await waitFor(() => {
    const n = read();
    return enabled(n) && n;
  }, label);
  button.click();
  await sleep(25);
}
function enter(field, value) {
  if (!enabled(field) || field.readOnly) throw Error("NYC311 is not accepting this field.");
  field.focus();
  field.value = value;
  field.dispatchEvent(new Event("input", { bubbles: true }));
  field.dispatchEvent(new Event("change", { bubbles: true }));
}
function sibling(label, selector) {
  const node = find("label", label);
  let next = node?.nextElementSibling;
  while (next && !next.matches(selector) && !next.matches("label")) next = next.nextElementSibling;
  return next?.matches(selector) && visible(next) ? textOf(next) : "";
}
const step = () => location.pathname.toLowerCase().replace(/\/$/, "");
const creation = (name) => "/servicerequest-create/" + name;
function signedIn() {
  return [...document.querySelectorAll("a[href]")].some((a) => {
    const url = new URL(a.href);
    return url.origin === CITY && /(?:logoff|signout|logout)/i.test(url.pathname);
  });
}
function message(value) {
  if (location.origin === TENANT) {
    document.getElementById("helper-state").textContent = value;
    return;
  }
  let note = document.getElementById("tenant311-note");
  if (!note) {
    note = document.createElement("aside");
    note.id = "tenant311-note";
    note.setAttribute("role", "status");
    const title = document.createElement("strong");
    title.textContent = "311 Alerts";
    note.append(title, document.createElement("p"));
    document.body.prepend(note);
  }
  note.lastElementChild.textContent = value;
}
function nyTime(iso) {
  const date = new Date(iso);
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/New_York",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: true,
  }).formatToParts(date);
  const p = Object.fromEntries(parts.map((v) => [v.type, v.value]));
  const local = new Intl.DateTimeFormat("en-US", {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: true,
  }).formatToParts(date);
  const l = Object.fromEntries(local.map((v) => [v.type, v.value]));
  if (!["year", "month", "day", "hour", "minute", "dayPeriod"].every((k) => p[k] === l[k]))
    throw Error(
      "This city date picker uses your phone’s local time. Use the Mac review for this New York observation.",
    );
  return {
    ...p,
    display:
      p.month + "/" + p.day + "/" + p.year + " " + p.hour + ":" + p.minute + " " + p.dayPeriod,
  };
}
function sameObservedTime(value, expected) {
  const parts = /^(\d{1,2})\/(\d{1,2})\/(\d{4}),? (\d{1,2}):(\d{2}) (AM|PM)$/.exec(words(value));
  return Boolean(
    parts &&
      ["month", "day", "year", "hour", "minute"].every(
        (k, i) => Number(parts[i + 1]) === Number(expected[k]),
      ) &&
      parts[6] === expected.dayPeriod,
  );
}
async function pickerTime(menu, part, target, modulus) {
  const button = () => named("Open " + part + " overlay", menu);
  const initial = Number(textOf(button())) % modulus;
  if (!Number.isInteger(initial) || !button()) throw Error("The city time picker changed.");
  const forward = (target - initial + modulus) % modulus,
    backward = (initial - target + modulus) % modulus;
  const action = (forward <= backward ? "Increment " : "Decrement ") + part;
  for (let i = 0; i < Math.min(forward, backward); i++)
    await press(() => named(action, menu), action);
  if (Number(textOf(button())) % modulus !== target)
    throw Error("The city time did not match the observation.");
}
async function dateControl(observed) {
  const when = nyTime(observed);
  const picker = await waitFor(
    () => find('[aria-label="Datepicker input"] input[readonly]'),
    "observation date picker",
  );
  picker.click();
  const menu = await waitFor(
    () => find('[role="dialog"][aria-label="Datepicker menu"]'),
    "date menu",
  );
  const months = [
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
  ];
  for (let i = 0; i < 13; i++) {
    const month = months.indexOf(textOf(named("Open months overlay", menu)));
    const yr = Number(textOf(named("Open years overlay", menu)));
    if (month < 0 || !yr) throw Error("The city calendar changed.");
    const diff = (Number(when.year) - yr) * 12 + Number(when.month) - 1 - month;
    if (!diff) break;
    if (i === 12) throw Error("Observation outside the available calendar.");
    const direction = diff < 0 ? "Previous month" : "Next month";
    await press(() => named(direction, menu), direction);
  }
  const day = unique(
    [...menu.querySelectorAll('[role="gridcell"]')].filter(
      (cell) =>
        visible(cell) &&
        textOf(cell) === String(Number(when.day)) &&
        cell.querySelector(".dp__cell_inner:not(.dp__cell_offset)"),
    ),
    "day",
  );
  await press(() => day, "observed day");
  await press(() => named("Open time picker", menu), "time picker");
  await pickerTime(menu, "hours", Number(when.hour) % 12, 12);
  await pickerTime(menu, "minutes", Number(when.minute), 60);
  if (textOf(named("Switch AM/PM mode", menu)) !== when.dayPeriod)
    await press(() => named("Switch AM/PM mode", menu), "AM or PM");
  await press(
    () =>
      unique(
        [...menu.querySelectorAll("button,span,div,[role=button]")].filter(
          (n) =>
            visible(n) &&
            textOf(n) === "Select" &&
            ![...n.children].some((c) => visible(c) && textOf(c) === "Select"),
        ),
        "Select",
      ),
    "selected date",
  );
  if (!sameObservedTime(picker.value, when))
    throw Error("The date shown by NYC311 differs from the source.");
}
