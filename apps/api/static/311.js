const el = id => document.getElementById(id);
const match = /^#([1-9]\d*)\.([0-9a-f]{64})$/.exec(location.hash);
const pairCode = /^#pair\.([\w-]{24})$/.exec(location.hash);
history.replaceState(null, "", location.pathname);
window.addEventListener("hashchange", () => {
  if (/^#(?:pair\.[\w-]{24}|[1-9]\d*\.[0-9a-f]{64})$/.test(location.hash)) location.reload();
});
let timer;
let busy = false;
let resumeRevision = null;
const format = value => new Date(value).toLocaleString("en-US", {
  dateStyle:"medium",timeStyle:"short",timeZone:"America/New_York"
}) + " New York time";

async function request(action="", data) {
  const options = {method: action ? "POST":"GET", cache:"no-store", credentials:"omit",
    headers:{Authorization:"Bearer "+match[2]}};
  if (data) {
    options.headers["Content-Type"]="application/json";
    options.body=JSON.stringify(data);
  }
  const res=await fetch("/operator/311/"+match[1]+action,options);
  const body=await res.json();
  if (!res.ok) throw Error(typeof body.detail==="string" ? body.detail:"Unable to verify this request.");
  return body;
}
async function refresh() {
  clearTimeout(timer);
  const v=await request();
  el("all-complaints").hidden=!localStorage.getItem("311-alert-device");
  const messages={
    owner_history_ready:"Check the filled details, then open NYC311 to verify and submit. The case number returns automatically.",
    owner_review_ready:"Your elevator report is ready. Open its filled NYC311 form to verify and submit.",
    awaiting_human_verification:"Open the filled form to complete NYC311’s verification and submit. The case number returns automatically.",
    claimed:"The worker is preparing or checking the city Review page.",
    submitting:"Submission is in progress. Wait for the receipt.",
    submission_unknown:"The outcome requires receipt reconciliation.",
    skipped:"This report is no longer current. A new observation is needed.",
    submitted:v.receipt ? "Verified NYC311 case "+v.receipt+(v.receipt_observed ? " for the report observed "+format(v.receipt_observed) : "")+"." : "Checking the city receipt."
  };
  el("heading").textContent=v.state==="submitted" ? "Your 311 receipt" :
    v.owner_filing && !v.safari_filing ? "Your manual 311 filing" : "Your prepared 311 complaint";
  const windowOpen=Date.now()<Date.parse(v.expires);
  el("status").textContent=v.pending_source_review ? "Checking newer tenant messages before this complaint can be filed." :
    v.phone_receipt_pending ? "NYC311 issued a number. Checking it against the city record." :
    v.state==="submission_unknown" ? messages.submission_unknown :
    v.safari_filing && !windowOpen ? "The filing window has ended. Keep the original city tab for its receipt." :
    v.safari_review_ready ? "Your form reached Review in NYC311. If you submitted, keep the confirmation tab open so its number can return here. If you still see Review, finish verification and tap Complete and Submit once if the page stays open." :
    v.safari_filing ? "Your complaint is open in Safari. Choose the existing NYC311 tab to continue. Its case number will appear here automatically." :
    v.owner_filing ? "You have reserved this complaint for phone filing." :
    (v.state==="awaiting_human_verification" && !v.can_open ? "The report needs fresh evidence or another review before filing." :
    (messages[v.state] || "This complaint is no longer available for this action."));
  el("details").hidden=!(v.can_open || v.owner_filing);
  if (!el("details").hidden) {
    el("description").textContent=v.description;
    el("address").textContent=v.address;
    el("observed").textContent=format(v.observed);
    el("expires").textContent=format(v.expires);
  }
  el("automatic").hidden=!v.can_open;
  el("safari-open").hidden=!v.can_open;
  el("open").hidden=el("mac-help").hidden=v.mac_available===false;
  const safariUrl="/phone-311/start#"+match[1]+"."+match[2];
  if(v.can_open) el("safari-review").href=safariUrl;
  const activeSafari=v.safari_filing && v.state==="submitting" && !v.phone_receipt_pending && windowOpen;
  resumeRevision=activeSafari && localStorage.getItem("311-alert-device") ? v.safari_resume_revision : null;
  el("safari-active").hidden=!activeSafari;
  if(activeSafari) {
    el("safari-return").href=safariUrl;
    el("safari-return").textContent=resumeRevision ? "Resume prefilled form" : "Open Safari to continue";
    if(resumeRevision) el("status").textContent="Your draft can continue in Safari. Resume it here to fill the city form for this same complaint.";
  }
  el("manual").hidden=!v.owner_filing || v.phone_receipt_pending || (v.safari_filing && !v.safari_review_ready);
  if (v.owner_filing && !v.safari_filing) el("receipt-entry").open=true;
  el("routes").hidden=!v.can_file;
  if (v.phone_receipt_pending || ["claimed","submitting","submission_unknown","owner_history_ready","owner_review_ready","awaiting_human_verification"].includes(v.state))
    timer=setTimeout(()=>run(refresh),15000);
  return v;
}
async function refreshOnReturn() {
  const card = await refresh();
  const device = localStorage.getItem("311-alert-device");
  if (!device || !card.receipt) return;
  const response = await fetch("/operator/311-push/work", {
    cache:"no-store", credentials:"omit", headers:{Authorization:"Bearer "+device},
  });
  if (!response.ok) return;
  const queue = await response.json();
  if (queue.items.length || queue.pending_source_reviews ||
      (queue.last_verified_case && queue.last_verified_case !== card.receipt))
    location.replace("/operator/311");
}
async function run(fn) {
  if (busy) return;
  busy=true;
  document.querySelectorAll("button").forEach(b=>b.disabled=true);
  el("error").textContent="";
  try {await fn();}
  catch(e) {el("error").textContent=e.message || "Connection unavailable. Reopen your alert to retry.";}
  finally {busy=false;document.querySelectorAll("button").forEach(b=>b.disabled=false);}
}
el("open").onclick=()=>run(async()=>{
  await request("/open");await refresh();
  el("status").textContent="The city Review has been requested on the Mac. Complete the verification there.";
});
el("phone").onclick=()=>run(async()=>{await request("/phone");await refresh();});
el("receipt").onsubmit=e=>{
  e.preventDefault();
  run(async()=>{await request("/receipt",{number:el("number").value,issued_to_me_for_this_report:el("attest").checked});await refresh();});
};
async function enableSafariTap() {
  const device=localStorage.getItem("311-alert-device");
  if(!device) return;
  const res=await fetch("/operator/311-push/safari-setup",{cache:"no-store",credentials:"omit",
    headers:{Authorization:"Bearer "+device}});
  if(!res.ok) return;
  const setup=await res.json();
  el("case-safari-setup").querySelector("a").href=setup.url;
  el("case-safari-setup").hidden=Boolean(setup.checked_at);
  if(!setup.checked_at) return;
  const link=el("safari-review");
  if(link.dataset.tapReady) return;
  link.dataset.tapReady="true";
  link.addEventListener("click",e=>{
    if(!e.isTrusted) return;
    const nonce=crypto.randomUUID();
    link.href="/phone-311/start#go."+match[1]+"."+match[2]+"."+nonce;
    fetch("/operator/311/"+match[1]+"/safari/tap",{method:"POST",cache:"no-store",keepalive:true,credentials:"omit",
      headers:{Authorization:"Bearer "+match[2],"Content-Type":"application/json"},body:JSON.stringify({attempt:nonce})}).catch(()=>{});
  });
}
if (match) {
  el("safari-return").addEventListener("click",e=>{
    const device=localStorage.getItem("311-alert-device");
    if(!e.isTrusted || !resumeRevision || !device) return;
    const attempt=crypto.randomUUID();
    e.currentTarget.href="/phone-311/start#move."+match[1]+"."+match[2]+"."+attempt;
    fetch("/operator/311/"+match[1]+"/safari/resume", {method:"POST",cache:"no-store",credentials:"omit",keepalive:true,
      headers:{Authorization:"Bearer "+match[2],"X-311-Device":device,"Content-Type":"application/json"},
      body:JSON.stringify({attempt,revision:resumeRevision})}).catch(()=>{});
  });
  run(refresh);enableSafariTap().catch(()=>{});
  window.addEventListener("pageshow", e => { if (e.persisted) run(refreshOnReturn); });
  document.addEventListener("visibilitychange",()=>{
    if(!document.hidden) {
      run(refreshOnReturn);
      enableSafariTap().catch(()=>{});
    }
  });
}
else {
  el("heading").textContent="311 Alerts";
  el("status").textContent="Receive a notice when a prepared complaint needs your verification.";
  el("setup").hidden=false;
  if (pairCode) el("code").value=pairCode[1];
}
