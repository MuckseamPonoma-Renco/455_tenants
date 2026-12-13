if (!match) {
  const setup = el("pairing");
  const note = el("device-status");
  const saved = "311-alert-device";
  let device = localStorage.getItem(saved);
  let timer;
  let polls = 0;
  const capable = "serviceWorker" in navigator && "PushManager" in window && "Notification" in window;

  async function api(path, credential, data) {
    const res = await fetch("/operator/311-push/" + path, {
      method: data ? "POST" : "GET", cache: "no-store", credentials: "omit",
      headers: {Authorization: "Bearer " + credential, "Content-Type": "application/json"},
      body: data ? JSON.stringify(data) : undefined
    });
    const value = await res.json();
    if (!res.ok) throw Error(typeof value.detail === "string" ? value.detail : "The request failed. Try again.");
    return value;
  }

  function describe(status) {
    if (status.opened) return "You opened the test notification on this device.";
    if (status.shown) return "The phone reported displaying the test. Tap the notification to confirm you saw it.";
    if (status.transport === "accepted") return "The push service accepted the test. Waiting for this phone to display it…";
    if (status.transport === "subscription_expired") return "The phone subscription expired. Request a fresh pairing code.";
    return status.transport ? "Delivery is unconfirmed. Check this phone’s notification settings." : "This phone is paired.";
  }

  async function status() {
    clearTimeout(timer);
    const value = await api("status", device);
    note.textContent = describe(value);
    if (!value.opened && polls++ < 16) timer = setTimeout(() => status().catch(showError), 4000);
  }
  function showError(error) { note.textContent = error.message; }

  function paired() {
    setup.hidden = true;
    el("install").hidden = true;
    el("retest").hidden = false;
    el("safari-setup").hidden = false;
    api("safari-setup",device).then(value=>{
      const link=el("safari-setup").querySelector("a");
      link.href=value.url;
      if(value.checked_at) {
        link.textContent="Check iPhone Safari setup";
        el("retest").textContent="Test the Safari notification";
      }
    }).catch(showError);
  }

  let workTimer;
  async function loadWork() {
    clearTimeout(workTimer);
    const {items, last_verified_case, last_case_filed_at, pending_source_reviews} = await api("work", device);
    const list = el("work-list");
    list.replaceChildren();
    list.hidden = true;
    if (items.length === 1 && !pending_source_reviews) {
      location.replace(items[0].url);
      return;
    }
    if (pending_source_reviews) {
      el("status").textContent = "Checking newer tenant messages before the affected complaints can be filed.";
      if (!document.hidden) workTimer = setTimeout(() => loadWork().catch(showError), 30000);
    } else if (items.length) el("status").textContent = "Choose the complaint to review.";
    else if (last_verified_case) el("status").textContent = "No complaints are waiting. Last verified case "+last_verified_case+(last_case_filed_at ? ", filed "+format(last_case_filed_at) : "")+".";
    else el("status").textContent = "No complaints are waiting for you.";
    for (const item of items) {
      const li = document.createElement("li");
      const link = document.createElement("a");
      link.href = item.url;
      link.textContent = item.description + " · " + format(item.observed);
      li.append(link);
      list.append(li);
    }
    list.hidden = !items.length;
  }
  async function test() {
    polls = 0;
    await api("test", device, {});
    await status();
  }
  setup.onsubmit = async e => {
    e.preventDefault();
    if (!capable) return;
    const button = setup.querySelector("button");
    button.disabled = true;
    try {
      const permission = await Notification.requestPermission();
      if (permission !== "granted") throw Error("Allow notifications for 311 Alerts in this device’s settings.");
      const code = el("code").value.trim();
      const {key} = await api("key", code);
      await navigator.serviceWorker.register("/operator/311-worker.js");
      const registration = await navigator.serviceWorker.ready;
      const raw = atob(key.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - key.length % 4) % 4));
      const applicationServerKey = Uint8Array.from(raw, ch => ch.charCodeAt(0));
      const sub = await registration.pushManager.getSubscription() ||
        await registration.pushManager.subscribe({userVisibleOnly: true, applicationServerKey});
      const result = await api("enroll", code, sub.toJSON());
      device = result.device;
      localStorage.setItem(saved, device);
      el("code").value = "";
      paired();
      await test();
    } catch (error) { showError(error); }
    finally { button.disabled = false; }
  };
  el("retest").onclick = () => test().catch(showError);
  if (!capable && !device) {
    setup.hidden = true;
    note.textContent = "Open the installed 311 Alerts app in a browser that supports notifications.";
  } else if (device) {
    paired();
    loadWork().catch(showError);
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden) loadWork().catch(showError);
    });
    navigator.serviceWorker?.addEventListener("message", event => {
      if (!document.hidden && event.data === "311-work-changed") loadWork().catch(showError);
    });
    if(navigator.serviceWorker) navigator.serviceWorker.register("/operator/311-worker.js",{updateViaCache:"none"})
      .then(reg=>{reg.active?.postMessage("retry-receipts");return reg.update();}).catch(showError);
    status().catch(error => { setup.hidden = false; showError(error); });
  }
}
