// This page also opens in iPhone browser views where the Userscripts extension is absent.
(() => {
  const credential = "[1-9]\\d*\\.[0-9a-f]{64}";
  const attempt = "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}";
  const complaint = new RegExp("^(?:#" + credential + "|#(?:go|move)\\." + credential + "\\." + attempt + ")$");
  if (location.protocol !== "https:" || !complaint.test(location.hash)) return;

  const setup = document.getElementById("helper-setup");
  const recovery = document.getElementById("safari-handoff");
  const address = location.origin + location.pathname + location.hash;
  const link = document.getElementById("launch-safari");
  link.href = "x-safari-https://" + location.host + location.pathname + location.hash;
  document.getElementById("copy-complaint").addEventListener("click", async () => {
    const result = document.getElementById("copy-status");
    try {
      await navigator.clipboard.writeText(address);
      result.textContent = "Copied. Paste this link into Safari’s address bar.";
    } catch {
      result.textContent = "Use the Safari compass in the browser toolbar to open this page.";
    }
  });

  // The helper hides its setup panel when it takes ownership of the page.
  // It can start either before or after this first-party script.
  const render = () => { recovery.hidden = setup.hidden; };
  new MutationObserver(render).observe(setup, {attributes: true, attributeFilter: ["hidden"]});
  render();
})();
