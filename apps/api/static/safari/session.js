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
async function captureSummary() {
  let summaryId = new URLSearchParams(location.search).get("id");
  const receipt = await new Promise((resolve) => {
    const changes = new MutationObserver(check);
    function finish(value) {
      changes.disconnect();
      window.removeEventListener("pageshow", check);
      window.removeEventListener("popstate", check);
      document.removeEventListener("visibilitychange", check);
      resolve(value);
    }
    function check() {
      const id = new URLSearchParams(location.search).get("id");
      if (step() !== "/sr-summary" || (summaryId && id !== summaryId)) {
        finish(null);
        return;
      }
      summaryId = id;
      const candidate = cityReceipt(state.previous);
      if (candidate) finish(candidate);
    }
    changes.observe(document, {
      subtree: true, childList: true, characterData: true,
      attributes: true, attributeFilter: ["href", "class", "style", "hidden"],
    });
    window.addEventListener("pageshow", check);
    window.addEventListener("popstate", check);
    document.addEventListener("visibilitychange", check);
    check();
  });
  if (receipt) await sendReceipt(receipt);
}
async function onReview() {
  await waitFor(() => submitButton(), "Complete and Submit");
  review(state.form, state.weather);
  let confirmed = false;
  let checkFailure = "";
  let validatedClick = false;
  let checking = false;
  async function confirmReview() {
    if (confirmed || checking || step() !== creation("review")) return;
    checking = true;
    try {
      await api("/safari/review-ready", { attempt: state.attempt });
      confirmed = true;
      if (step() === creation("review")) {
        message(state.requested
          ? "Keep this tab open for the city receipt. Its number returns to 311 Alerts automatically."
          : "Complete NYC311’s verification. If Review stays open, tap Complete and Submit once. Keep this tab open for your case number.");
      }
    } catch (error) {
      checkFailure = error.message || "311 Alerts could not confirm the prepared form.";
      if (step() === creation("review")) message(checkFailure);
    } finally {
      checking = false;
    }
  }
  function seenSubmit(event) {
    const button = submitButton();
    if (!button) return;
    const finalClick = event.type === "click" && button.contains(event.target);
    const nativeSubmit = event.type === "submit" && event.target.contains(button);
    if (!finalClick && !nativeSubmit) return;
    if (nativeSubmit && validatedClick) return; // The native submit can be part of this click.
    // Let NYC311 process the owner's gesture. Recheck the displayed source fields
    // synchronously, before the city's click or submit handlers run.
    try {
      if (!confirmed) {
        void confirmReview();
        throw Error(checkFailure || "311 Alerts is checking the prepared form.");
      }
      if (Date.now() >= state.form.expires * 1000) throw Error("This complaint’s filing window has ended.");
      review(state.form, state.weather);
    } catch (error) {
      event.preventDefault();
      event.stopImmediatePropagation();
      message(error.message);
      return;
    }
    if (finalClick) {
      validatedClick = true;
      setTimeout(() => { validatedClick = false; }, 0);
    }
    if (state.requested) return;
    state.requested = true;
    persist().catch(() => {});
  }
  if (!state.reviewed) {
    state.reviewed = true;
    state.previous = priorNumbers();
    await persist();
  }
  document.addEventListener("click", seenSubmit, true);
  document.addEventListener("submit", seenSubmit, true);
  window.addEventListener("online", confirmReview);
  document.addEventListener("visibilitychange", confirmReview);
  try {
    await confirmReview();
    // The city can navigate to its summary on verification or on native Submit.
    // A full navigation starts a new helper with the same saved review.
    if (step() === creation("review")) {
      await new Promise((resolve) => {
        const observer = new MutationObserver(() => {
          if (step() === creation("review")) return;
          observer.disconnect();
          resolve();
        });
        observer.observe(document, { childList: true, characterData: true, subtree: true });
      });
    }
  } finally {
    document.removeEventListener("click", seenSubmit, true);
    document.removeEventListener("submit", seenSubmit, true);
    window.removeEventListener("online", confirmReview);
    document.removeEventListener("visibilitychange", confirmReview);
  }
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
    await captureSummary();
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
      await api("/safari/before-review", { attempt: state.attempt });
      await next("who", "review");
    }
    if (name === "review") await onReview();
  }
  if (step() === "/sr-summary" && state.reviewed) await captureSummary();
}
async function bridge() {
  document.getElementById("helper-setup").hidden = true;
  const move = /^#move\.([1-9]\d*)\.([0-9a-f]{64})\.([0-9a-f-]{36})$/.exec(location.hash);
  const wake = /^#go\.([1-9]\d*)\.([0-9a-f]{64})\.([0-9a-f-]{36})$/.exec(location.hash);
  const token = move || wake || /^#([1-9]\d*)\.([0-9a-f]{64})$/.exec(location.hash);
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
  if (token && (!state || state.job !== token[1] || state.proof !== token[2] || (move && state.attempt !== move[3]))) {
    const sameUnreviewed = move && state?.job === token[1] && state.proof === token[2] &&
      !state.reviewed && !state.requested && !state.receipt;
    if (state && (state.receipt || state.form?.expires * 1000 > Date.now()) && !sameUnreviewed)
      throw Error(
        "This Safari tab already owns a complaint. Finish it or open the next alert in a new tab.",
      );
    if (handle) await forget();
    handle = crypto.randomUUID();
    state = {
      job: token[1],
      proof: token[2],
      attempt: move ? move[3] : crypto.randomUUID(),
      tap: wake?.[3],
      resume: Boolean(move),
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
  if (info.safari_filing && ((!state.form && !state.resume) || state.reviewed || state.requested || info.phone_receipt_pending)) {
    document.getElementById("helper-setup").open = false;
    if (info.phone_receipt_pending)
      message("The city issued a receipt. Return to 311 Alerts for its verified number.");
    else if (state.form)
      message("Use Safari’s Back button to return to the city review or confirmation in this tab.");
    else if (info.safari_resume_revision)
      message("Open your 311 Alerts icon and tap Resume prefilled form. The paired app can bring this draft into Safari.");
    else
      message("In Safari’s tab overview, choose your original NYC311 tab. The prepared form and its receipt belong to that tab.");
    if (!state.form) await forget();
    return;
  }
  if (!info.can_open && !state.form && !(state.resume && info.safari_filing && !info.safari_review_ready))
    throw Error("This complaint is no longer waiting for a new phone review.");
  document.getElementById("helper-setup").open = false;
  message(
    info.description +
      " Observed " +
      new Date(info.observed).toLocaleString("en-US", { timeZone: "America/New_York" }) +
      " New York time.",
  );
  const start = document.getElementById("start-review");
  if (state.form) start.textContent = "Continue preparing this complaint";
  start.hidden = false;
  async function prepare(fromTap) {
    const body = { attempt: state.attempt, resumable: true, ...(state.resume ? { resume: true } : {}),
      ...(fromTap && state.tap ? { tap: state.tap } : {}) };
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
  if ((state.tap || state.resume) && !state.form) {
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
  function retrySavedReceipt() {
    if (state?.receipt) sendReceipt(state.receipt).catch((e) => message(e.message));
  }
  window.addEventListener("online", () => {
    retryKnownReceipts().catch(() => {});
    retrySavedReceipt();
  });
  window.addEventListener("pageshow", retrySavedReceipt);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) retrySavedReceipt();
  });
  if (location.origin === TENANT) {
    window.addEventListener("hashchange", () => {
      if (/^#(?:go\.|move\.|check(?:go)?\.|[1-9]\d*\.)/.test(location.hash)) location.reload();
    });
    await bridge();
  } else await city();
} catch (error) {
  message(error.message || "Check the filing status in 311 Alerts.");
}
