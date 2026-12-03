if (window.top !== window.self || ![TENANT, CITY].includes(location.origin)) return;
const tab = (await GM.getTab()) || {};
let handle = tab.tenant311Review;
let state = handle ? await GM.getValue("review-" + handle, null) : null;
const elevatorArticle =
  location.origin === CITY &&
  step() === "/article" &&
  new URL(location.href).searchParams.get("kanumber") === "KA-02015";
// The city can show the signed-in heading while a footer script still blocks parsing.
// Only the setup check can proceed at that point. Filing still waits for the complete DOM.
if (document.readyState === "loading" && !(elevatorArticle && state?.setupTicket)) {
  await new Promise((resolve) => {
    document.addEventListener("DOMContentLoaded", resolve, { once: true });
  });
}
const persist = () => GM.setValue("review-" + handle, state);
const forget = async () => {
  if (handle) await GM.deleteValue("review-" + handle);
  delete tab.tenant311Review;
  await GM.saveTab(tab);
  state = null;
};
function tenantRequest(path, data, proof) {
  const url = TENANT + path;
  return new Promise((resolve, reject) => {
    GM.xmlHttpRequest({
      method: data ? "POST" : "GET",
      url,
      timeout: 26000,
      headers: {
        ...(proof ? { Authorization: "Bearer " + proof } : {}),
        ...(data ? { "Content-Type": "application/json" } : {}),
      },
      data: data ? JSON.stringify(data) : undefined,
      onload: (r) => {
        try {
          if (r.finalUrl && new URL(r.finalUrl).origin !== TENANT)
            throw Error("Unexpected verification service origin.");
          const v = JSON.parse(r.responseText);
          if (r.status < 200 || r.status >= 300) {
            const error = Error(
              typeof v.detail === "string" ? v.detail : "Filing status must be checked.",
            );
            error.status = r.status;
            throw error;
          }
          resolve(v);
        } catch (error) {
          reject(error);
        }
      },
      onerror: () => reject(Error("Cannot reach 311 Alerts. Keep this tab open.")),
      ontimeout: () => reject(Error("311 Alerts did not answer. Keep this tab open.")),
    });
  });
}
const api = (path, data) => tenantRequest("/operator/311/" + state.job + path, data, state.proof);
async function retryKnownReceipts() {
  for (const key of await GM.listValues()) {
    if (!key.startsWith("review-") || key === "review-" + handle) continue;
    const prior = await GM.getValue(key, null);
    if (
      prior?.form?.expires &&
      !prior.receipt &&
      Date.now() > prior.form.expires * 1000 + 86400000
    ) {
      await GM.deleteValue(key);
      continue;
    }
    if (!prior?.receipt || !prior.job || !prior.proof) continue;
    try {
      await tenantRequest(
        "/operator/311/" + prior.job + "/safari/receipt",
        { attempt: prior.attempt, ...prior.receipt },
        prior.proof,
      );
      await GM.deleteValue(key);
    } catch {
      /* The original city receipt remains available on this device. */
    }
  }
}
let deliveringReceipt = null;
function sendReceipt(receipt) {
  if (!deliveringReceipt)
    deliveringReceipt = deliverReceipt(receipt).finally(() => {
      deliveringReceipt = null;
    });
  return deliveringReceipt;
}
async function deliverReceipt(receipt) {
  state.receipt = receipt;
  await persist();
  message("NYC311 issued " + receipt.number + ". Sending its receipt to 311 Alerts…");
  for (let retry = 0; retry < 5; retry++) {
    try {
      await api("/safari/receipt", { attempt: state.attempt, ...receipt });
      await forget();
      message(
        "NYC311 issued " +
          receipt.number +
          ". The Mac has the receipt and will verify it and update the public log.",
      );
      return;
    } catch (error) {
      if (retry === 4)
        throw Error(
          "NYC311 issued " +
            receipt.number +
            ". Reopen this tab to send the saved receipt to 311 Alerts.",
        );
      await sleep([1000, 3000, 8000, 15000][retry]);
    }
  }
}
async function onReview() {
  await waitFor(() => submitButton(), "Complete and Submit");
  review(state.form, state.weather);
  const ends = Math.min(state.form.expires * 1000, Date.now() + 15 * 60000);
  let waitingForEnabledControl = !enabled(submitButton());
  let anotherSubmit = false,
    ownClick = false;
  function seenSubmit(event) {
    const button = submitButton();
    if (ownClick || !button) return;
    if (
      event.target === button ||
      button.contains(event.target) ||
      (event.type === "submit" && event.target.contains(button))
    ) {
      anotherSubmit = true;
      state.requested = true;
      persist().catch(() => {});
    }
  }
  document.addEventListener("click", seenSubmit, true);
  document.addEventListener("submit", seenSubmit, true);
  if (!state.reviewed) {
    state.reviewed = true;
    state.previous = priorNumbers();
    await persist();
  }
  await api("/safari/review-ready", { attempt: state.attempt });
  // Read only the city's ordinary Submit control. The owner handles any
  // verification in the city page. Never enter or interact with challenge frames.
  const challengeVisible = () =>
    [...document.querySelectorAll("iframe")].some(
      (f) => visible(f) && /captcha|verification/i.test(f.title + " " + f.src),
    );
  if (step() === creation("review"))
    message(
      !waitingForEnabledControl && challengeVisible()
        ? "Complete NYC311’s verification here. If NYC311 keeps Complete and Submit enabled throughout, tap it once. 311 Alerts will save the city receipt."
        : "Complete NYC311’s verification here. Keep this tab open while 311 Alerts finishes your complaint.",
    );
  while (step() === creation("review") && Date.now() < ends) {
    if (!enabled(submitButton())) waitingForEnabledControl = true;
    if (
      !state.requested &&
      enabled(submitButton()) &&
      (waitingForEnabledControl || !challengeVisible())
    ) {
      if (document.hidden) {
        await sleep(300);
        continue;
      }
      review(state.form, state.weather);
      state.requested = true;
      await persist();
      await api("/safari/submit-permission", { attempt: state.attempt });
      if (step() !== creation("review")) break;
      if (anotherSubmit) continue;
      review(state.form, state.weather);
      const submit = submitButton();
      if (!enabled(submit))
        throw Error(
          "The city form changed. Check this tab for a receipt before trying anything else.",
        );
      ownClick = true;
      try {
        submit.click();
      } finally {
        ownClick = false;
      }
      message("Waiting for NYC311’s case number. Keep this tab open.");
    }
    await sleep(250);
  }
  document.removeEventListener("click", seenSubmit, true);
  document.removeEventListener("submit", seenSubmit, true);
  if (step() === creation("review"))
    throw Error(
      "The city has not shown a receipt. Keep this tab for verification or reconciliation.",
    );
}
async function city() {
  if (!state) return;
  async function accountReady() {
    if (signedIn()) return true;
    try {
      await waitFor(signedIn, "the signed-in city menu", 6000);
      return true;
    } catch {
      return false;
    }
  }
  if (state.setupTicket) {
    if (step() === "" && (await accountReady())) {
      location.assign(ARTICLE);
      return;
    }
    if (!elevatorArticle) return;
    await waitFor(
      () =>
        [...document.querySelectorAll("h1,h2,h3,h4,button,[role=heading]")].some(
          (n) => visible(n) && textOf(n) === heading,
        ),
      "the official elevator report article",
    );
    if (!(await accountReady())) {
      message(
        "Sign in to NYC311 in this Safari tab and return to the elevator article to finish setup.",
      );
      return;
    }
    const checked = await tenantRequest("/operator/311-push/safari-checked", {
      ticket: state.setupTicket,
    });
    await GM.setValue("last-setup-check", checked.checked_at);
    await forget();
    location.replace(TENANT + "/phone-311/start#checked");
    return;
  }
  if (state.receipt) {
    await sendReceipt(state.receipt);
    return;
  }
  const formSteps = ["what", "where", "who", "review"];
  if (step() === "/servicerequest-create") {
    // NYC311 loads the form document before its router selects the active step.
    await waitFor(
      () => formSteps.some((name) => step() === creation(name)) || step() === "/sr-summary",
      "the city complaint step",
      30000,
    );
  }
  if (step() === "/sr-summary" && state.reviewed) {
    const result = await waitFor(
      () => cityReceipt(state.previous),
      "a unique new city case number",
      60000,
    );
    await sendReceipt(result);
    return;
  }
  if (Date.now() >= state.form.expires * 1000)
    throw Error("This report has expired. A fresh observation is needed.");
  if (!(await accountReady())) {
    message(
      "Sign in to your usual NYC311 account in this Safari tab. Return to this tab after NYC.ID sign-in.",
    );
    return;
  }
  if (step() === "") {
    location.assign(ARTICLE);
    return;
  }
  if (step() === "/article") {
    if (new URL(location.href).searchParams.get("kanumber") !== "KA-02015") return;
    const action = () =>
      find("a", "Report an elevator or escalator that is not working or is defective.");
    if (!action()) await press(() => named(heading), heading);
    await press(action, "the city elevator report link");
    await waitFor(() => step() === creation("what"), "the city What page", 20000);
  }
  for (const name of formSteps) {
    if (step() !== creation(name)) continue;
    if (state.reviewed && name !== "review")
      throw Error(
        "This tab already reached Review. Check for a receipt before any further action.",
      );
    await waitFor(() => find("h1,h2,h3,[role=heading]", heading), heading);
    if (name === "what") {
      state.weather = await what(state.form);
      await persist();
      await next("what", "where");
    }
    if (name === "where") {
      await where(state.form);
      await next("where", "who");
    }
    if (name === "who") {
      await who();
      await next("who", "review");
    }
    if (name === "review") await onReview();
  }
  if (step() === "/sr-summary" && state.reviewed)
    await sendReceipt(
      await waitFor(() => cityReceipt(state.previous), "a unique new city case number", 60000),
    );
}
async function bridge() {
  const wake = /^#go\.([1-9]\d*)\.([0-9a-f]{64})\.([0-9a-f-]{36})$/.exec(location.hash);
  const token = wake || /^#([1-9]\d*)\.([0-9a-f]{64})$/.exec(location.hash);
  const check = /^#(check|checkgo)\.((?:a\.)?\d{10}\.[0-9a-f]{64})$/.exec(location.hash);
  if (check) {
    if (state?.job) throw Error("Finish the complaint in this Safari tab before testing setup.");
    handle = crypto.randomUUID();
    state = { setupTicket: check[2], setupFromAlert: check[1] === "checkgo" };
    tab.tenant311Review = handle;
    await GM.saveTab(tab);
    await persist();
    history.replaceState(null, "", location.pathname);
  }
  if (state?.setupTicket) {
    if (state.setupFromAlert) {
      await waitFor(() => !document.hidden, "the foreground Safari tab");
      location.assign(ARTICLE);
      return;
    }
    message(
      "The helper is active on the tenant site. Check that Safari also allows it on the city’s public elevator article.",
    );
    const button = document.getElementById("start-review");
    button.textContent = "Check Safari on NYC311";
    button.hidden = false;
    button.onclick = (e) => {
      if (e.isTrusted && !document.hidden) location.assign(ARTICLE);
    };
    document.getElementById("helper-setup").open = false;
    return;
  }
  if (!token && !state) {
    if (location.hash === "#checked" && (await GM.getValue("last-setup-check", null)))
      message("Safari ran the helper on both sites. Open your next complaint from 311 Alerts.");
    else message("The 311 helper is active in Safari. Open a pending complaint from 311 Alerts.");
    document.getElementById("helper-setup").open = false;
    return;
  }
  if (token && (!state || state.job !== token[1] || state.proof !== token[2])) {
    if (state && state.form?.expires * 1000 > Date.now())
      throw Error(
        "This Safari tab already owns a complaint. Finish it or open the next alert in a new tab.",
      );
    if (handle) await forget();
    handle = crypto.randomUUID();
    state = {
      job: token[1],
      proof: token[2],
      attempt: crypto.randomUUID(),
      tap: wake?.[3],
      reviewed: false,
      requested: false,
    };
    tab.tenant311Review = handle;
    await GM.saveTab(tab);
    await persist();
  }
  if (token) history.replaceState(null, "", location.pathname);
  if (state.receipt) {
    await sendReceipt(state.receipt);
    return;
  }
  const info = await api("");
  if (info.receipt) {
    message("NYC311 issued " + info.receipt + ".");
    await forget();
    return;
  }
  if (!info.can_open && !state.form)
    throw Error("This complaint is no longer waiting for a new phone review.");
  document.getElementById("helper-setup").open = false;
  message(
    info.description +
      " Observed " +
      new Date(info.observed).toLocaleString("en-US", { timeZone: "America/New_York" }) +
      " New York time.",
  );
  const start = document.getElementById("start-review");
  start.hidden = false;
  async function prepare(fromTap) {
    const body = { attempt: state.attempt, ...(fromTap ? { tap: state.tap } : {}) };
    for (let i = 0; ; i++) {
      try {
        state.form = await api("/safari/start", body);
        break;
      } catch (error) {
        if (!fromTap || error.status !== 425 || i === 9) throw error;
        await sleep(450);
      }
    }
    await persist();
    location.assign(ARTICLE);
  }
  start.addEventListener("click", async (event) => {
    if (!event.isTrusted || document.hidden || start.disabled) return;
    start.disabled = true;
    try {
      await prepare(false);
    } catch (error) {
      message(error.message);
      start.disabled = false;
    }
  });
  if (state.tap && !state.form) {
    await waitFor(() => !document.hidden, "the foreground Safari tab");
    start.disabled = true;
    try {
      await prepare(true);
    } catch (error) {
      message(error.message);
      start.disabled = false;
    }
  }
}
try {
  retryKnownReceipts().catch(() => {});
  window.addEventListener("online", () => {
    retryKnownReceipts().catch(() => {});
    if (state?.receipt) sendReceipt(state.receipt).catch((e) => message(e.message));
  });
  if (location.origin === TENANT) {
    window.addEventListener("hashchange", () => {
      if (/^#(?:go\.|check(?:go)?\.|[1-9]\d*\.)/.test(location.hash)) location.reload();
    });
    await bridge();
  } else await city();
} catch (error) {
  message(error.message || "Check the filing status in 311 Alerts.");
}
