const HOME = "/operator/311";
const RECEIPTS = "tenant-311-receipts-v1";

async function sendReceipt(entry) {
  const res = await fetch(HOME + "-push/ack", {
    method: "POST", headers: {"Content-Type": "application/json"}, credentials: "omit",
    body: JSON.stringify(entry)
  });
  return res.ok || res.status === 403;
}

async function flushReceipts() {
  const cache = await caches.open(RECEIPTS);
  for (const key of await cache.keys()) {
    const entry = await (await cache.match(key)).json();
    try {
      if (await sendReceipt(entry)) await cache.delete(key);
    } catch { return; }
  }
}

async function receipt(data, kind) {
  const cache = await caches.open(RECEIPTS);
  const entry = {topic: data.topic, token: data.token, kind};
  await cache.put(HOME + "/receipt-" + data.topic + "-" + kind, new Response(JSON.stringify(entry)));
  await flushReceipts();
}

self.addEventListener("push", event => {
  event.waitUntil((async () => {
    const data = event.data.json();
    const url = new URL(data.url, self.location.origin);
    if (url.origin !== self.location.origin || url.pathname !== HOME || url.search) return;
    const tag = data.test ? "311-device-test" : data.topic;
    await self.registration.showNotification(data.test ? "311 alert test" : "NYC311 needs verification", {
      body: data.body, tag, data: {url: url.href, topic: data.topic, token: data.token},
      icon: "/operator/311-alerts.png"
    });
    await receipt(data, "shown");
  })());
});

self.addEventListener("notificationclick", event => {
  event.notification.close();
  const data = event.notification.data;
  const url = new URL(data.url);
  if (url.origin !== self.location.origin || url.pathname !== HOME) return;
  event.waitUntil(Promise.all([self.clients.openWindow(url.href), receipt(data, "opened")]));
});
self.addEventListener("message", event => {
  if (event.data === "retry-receipts") event.waitUntil(flushReceipts());
});
