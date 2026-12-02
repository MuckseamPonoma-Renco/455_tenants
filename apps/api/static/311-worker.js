const HOME = "/operator/311";
const RECEIPTS = "tenant-311-receipts-v1";
self.addEventListener("install",event=>event.waitUntil(self.skipWaiting()));
self.addEventListener("activate",event=>event.waitUntil(self.clients.claim()));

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
    const setup=data.test && /^\/phone-311\/start#checkgo\.a\.\d{10}\.[0-9a-f]{64}$/.test(data.setup||"") ? data.setup : null;
    await self.registration.showNotification(data.test ? "311 alert test" : "NYC311 needs verification", {
      body: data.body, tag, data: {url: url.href, topic: data.topic, token: data.token, safari: data.safari === true, setup},
      icon: "/operator/311-alerts.png"
    });
    await receipt(data, "shown");
    if (!data.test) {
      const windows = await self.clients.matchAll({type: "window"});
      for (const client of windows) client.postMessage("311-work-changed");
    }
  })());
});

self.addEventListener("notificationclick", event => {
  const data = event.notification.data;
  const url = new URL(data.url);
  if (url.origin !== self.location.origin || url.pathname !== HOME) return;
  const job = /^#([1-9]\d*)\.([0-9a-f]{64})$/.exec(url.hash);
  let destination=data.setup ? new URL(data.setup,self.location.origin).href : url.href;
  let tap=Promise.resolve();
  if (data.safari && job) {
    const nonce=crypto.randomUUID();
    destination=self.location.origin+"/phone-311/start#go."+job[1]+"."+job[2]+"."+nonce;
    tap=fetch(HOME+"/"+job[1]+"/safari/tap",{method:"POST",credentials:"omit",cache:"no-store",
      headers:{Authorization:"Bearer "+job[2],"Content-Type":"application/json"},body:JSON.stringify({attempt:nonce})});
  }
  const opening=self.clients.openWindow(destination).catch(error=>{
    if(destination===url.href) throw error;
    return self.clients.openWindow(url.href);
  });
  event.waitUntil(Promise.all([opening.then(()=>event.notification.close()),tap,receipt(data,"opened")]));
});
self.addEventListener("message", event => {
  if (event.data === "retry-receipts") event.waitUntil(flushReceipts());
});
