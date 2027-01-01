
window.addEventListener("error",e=>{
console.error("ThoVid error:",e.error||e.message);
});

window.addEventListener("unhandledrejection",e=>{
console.error("ThoVid promise error:",e.reason);
});

import{initializeApp}from"https://www.gstatic.com/firebasejs/9.22.2/firebase-app.js";
import{getAuth,createUserWithEmailAndPassword,signInWithEmailAndPassword,sendPasswordResetEmail,onAuthStateChanged,signOut,browserLocalPersistence,setPersistence,EmailAuthProvider,reauthenticateWithCredential}from"https://www.gstatic.com/firebasejs/9.22.2/firebase-auth.js";
import{getDatabase,ref,set,push,onValue,update,get,remove,runTransaction,query,orderByChild,limitToLast,equalTo}from"https://www.gstatic.com/firebasejs/9.22.2/firebase-database.js";

const firebaseConfig={apiKey:"AIzaSyC6Nkehr8eBc--wRbMbZIkxsn2hXZBsF1c",authDomain:"d-game-143eb.firebaseapp.com",databaseURL:"https://d-game-143eb-default-rtdb.firebaseio.com",projectId:"d-game-143eb",storageBucket:"d-game-143eb.appspot.com",messagingSenderId:"649556685021",appId:"1:649556685021:web:e541bdbbae5e0cce436b34"};

// ThoVid media server failover: one primary plus eight backups.
// The shared list feeds uploads, media, livestreams, games, Premium and other APIs.
// Every host must run a compatible backend version and share Firebase/Drive credentials.
const UPLOAD_SERVERS=[
"https://thovid-server.onrender.com",   // Main server (Server 1)
"https://thoserver-2.onrender.com",     // Backup (Server 2)
"https://thovidserver-3.onrender.com",  // Backup (Server 3)
"https://thovidserver4.onrender.com",   // Backup (Server 4)
"https://thovidserver5.onrender.com",   // Backup (Server 5)
"https://thovidserver6.onrender.com",   // Backup (Server 6)
"https://thovidsevrer7.onrender.com",   // Backup (Server 7)
"https://thovidsever8.onrender.com",     // Backup (Server 8)
"https://thovidserver9.onrender.com"    // Backup (Server 9)
].map(url=>url.replace(/\/+$/, ""));

const thovidServerRows = () => UPLOAD_SERVERS.map((url,index)=>({
server: "Server " + (index+1), role: index===0 ? "Primary" : "Backup", url
}));
console.info("ThoVid: " + UPLOAD_SERVERS.length + " media servers configured (primary + " + (UPLOAD_SERVERS.length-1) + " backups).");
console.table(thovidServerRows());
// Run thovidCheckServers() in the browser console for current connectivity.
// Avoid waking every sleeping Render instance on every normal page load.
window.thovidCheckServers = async function(){
const results = await Promise.all(thovidServerRows().map(async row=>{
const controller=new AbortController();
const timer=setTimeout(()=>controller.abort(),65000);
try{
const response=await fetch(row.url+"/health",{cache:"no-store",signal:controller.signal});
const data=await response.json().catch(()=>null);
return {...row,verifiedCleanup:data?.mediaCleanupVersion>=2,status:response.ok && data?.ok===true?"Healthy":"Unhealthy",http:response.status};
}catch(error){
return {...row,status:error.name==="AbortError"?"Timed out":"Network/CORS error",http:"—"};
}finally{clearTimeout(timer);}
}));
console.table(results);
return results;
};
console.info("ThoVid: run thovidCheckServers() to check the live health of every configured server.");


// ---------------------------------------------------------------------------
// ThoVid upload client v2
//  1. Ask every server (in parallel, tiny request) if it can take the video.
//     Busy / asleep / offline servers are skipped BEFORE any video is sent.
//  2. Send the video to the best server exactly once. The server answers 202
//     as soon as the bytes are on its disk.
//  3. Poll /upload/status (a few hundred bytes) until the server has converted
//     and saved it. A proxy 502 or a dropped connection after the video was
//     sent never causes a re-send: we just keep polling the same server.
//  4. The video is only sent to another server if the first one provably lost it.
// ---------------------------------------------------------------------------
const THOVID_UPLOAD_MAX_WAIT_MS = 100 * 60 * 1000;
const thovidSleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function thovidFetchJson(url, timeoutMs, init) {
const controller = new AbortController();
const timer = setTimeout(() => controller.abort(), timeoutMs);
try {
const response = await fetch(url, {
cache: "no-store",
headers: { "Accept": "application/json" },
...(init || {}),
signal: controller.signal
});
const body = await response.json().catch(() => null);
return { response, body };
} finally {
clearTimeout(timer);
}
}

// Cheap pre-flight. Also wakes a sleeping Render instance (can take ~50 s).
async function probeThoVidUploadServer(server, uploadId, fileSize) {
try {
const { response, body } = await thovidFetchJson(
server + "/upload/capacity?uploadId=" + encodeURIComponent(uploadId || "") + "&size=" + (Number(fileSize) || 0),
65000
);
if (!response.ok || !body || body.success !== true) return { server, ok: false, reason: "HTTP " + response.status };
return { server, ok: true, capacity: body, usable: body.accepting === true || body.resume === true };
} catch (error) {
return { server, ok: false, reason: error.name === "AbortError" ? "timed out" : (error.message || "network error") };
}
}

// Probes all candidates at once but still respects priority order: the highest
// priority usable server wins, and lower ones are only taken if the better ones
// have not answered within a few seconds of the first usable reply.
function thovidPickUploadServer(candidates, uploadId, fileSize) {
return new Promise(resolve => {
if (!candidates.length) return resolve({ picked: null, sawBusy: false });
const results = new Array(candidates.length).fill(null);
let decided = false;
let graceTimer = null;
const finish = () => {
if (decided) return;
decided = true;
clearTimeout(graceTimer);
const picked = results.find(r=>r?.usable&&r.capacity?.resume)||results.find(r=>r?.usable&&r.capacity?.chunkSize&&(fileSize>4194304))||results.find(r => r && r.ok && r.usable) || null;
const sawBusy = results.some(r => r && r.ok && !r.usable);
resolve({ picked, sawBusy });
};
const evaluate = () => {
// Do not let a sleeping primary block a healthy backup for 65 seconds.
// As soon as any server reports capacity, give higher-priority hosts
// a short 1.8s head start, then select the highest-priority usable
// result received so far. This lets Server 8 (and other backups)
// accept uploads while a sleeping server wakes in the background.
const anyUsable = results.some(r => r && r.ok && r.usable);
if(results.every(Boolean)){finish();return true}




if (anyUsable) {
if (!graceTimer) graceTimer = setTimeout(finish, 1800);
return true;
}

return false;
};
candidates.forEach((server, index) => {
probeThoVidUploadServer(server, uploadId, fileSize).then(result => {
results[index] = result;
if (decided) return;
if (evaluate()) return;
if (result.ok && result.usable && !graceTimer) graceTimer = setTimeout(finish, 5000);
});
});
});
}

function thovidSendUploadBody(server, form, uploadId, onProgress) {
return new Promise((resolve, reject) => {
const xhr = new XMLHttpRequest();
let bodySent = false;
let lastProgressAt = Date.now();
const stall = setInterval(() => {
// No byte moved for 2 minutes while still sending: the link is dead.
if (!bodySent && Date.now() - lastProgressAt > 120000) {
try { xhr.abort(); } catch {}
}
}, 10000);
const done = () => clearInterval(stall);
const fail = (message, extra) => {
done();
const error = new Error(message);
error.bodySent = bodySent;
Object.assign(error, extra || {});
reject(error);
};

xhr.open("POST", server + "/upload", true);
xhr.timeout = 0; // never abort a large upload on a timer
xhr.setRequestHeader("Accept", "application/json");
if (uploadId) xhr.setRequestHeader("X-ThoVid-Upload-Id", uploadId);

xhr.upload.onprogress = event => {
lastProgressAt = Date.now();
if (!event.lengthComputable || !event.total) return;
const percent = event.loaded / event.total * 100;
if (event.loaded >= event.total) bodySent = true;
if (onProgress) onProgress(percent, server, percent >= 100 ? "processing" : "sending");
};
xhr.upload.onload = () => {
bodySent = true;
if (onProgress) onProgress(100, server, "processing");
};
xhr.onload = () => {
done();
let body = null;
try { body = JSON.parse(xhr.responseText); } catch {}
if (xhr.status >= 200 && xhr.status < 300 && body && (body.success || body.accepted)) {
bodySent = true;
return resolve(body);
}
// 4xx (except busy/timeout) will fail identically elsewhere: stop.
const permanent = xhr.status >= 400 && xhr.status < 500 && ![408, 425, 429].includes(xhr.status) && body?.retryable === false;
const error = new Error((body && body.error) || ("HTTP " + xhr.status));
error.status = xhr.status;
error.bodySent = bodySent;
error.permanent = permanent;
error.busy = body?.busy === true || xhr.status === 503;
// A JSON answer came from OUR server, so it is a definite "no". A proxy-made
// 502/504 (HTML, no JSON) is not: the server may still hold the video.
error.definite = !!(body && body.success === false);
reject(error);
};
// Network error / proxy 502 AFTER the whole video went out is NOT a failure
// yet: the server may well have it. The caller checks /upload/status.
xhr.onerror = () => fail("Network error while uploading to " + server + ".");
xhr.ontimeout = () => fail("Upload timed out on " + server + ".");
xhr.onabort = () => fail("Upload to " + server + " stalled and was stopped.");
xhr.send(form);
});
}

// Polls one server until the upload is finished. Returns the result, or throws
// an Error with .permanent=true (don't try another server) or .lost=true (the
// server forgot the upload, so sending it again is the only option).
async function thovidWaitForUploadJob(server, uploadId, onProgress, uncertain) {
const deadline = Date.now() + THOVID_UPLOAD_MAX_WAIT_MS;
let unknownSince = 0;
let seenOnServer = false;
let contactErrors = 0;

while (Date.now() < deadline) {
let wait = 3000;
try {
const { response, body } = await thovidFetchJson(server + "/upload/status/" + encodeURIComponent(uploadId), 15000);
contactErrors = 0;

if (response.ok && body && body.success && body.fileId) return body;

if (response.status === 202 && body && body.pending) {
seenOnServer = true;
unknownSince = 0;
if (body.state === "queued") onProgress && onProgress(100, server, "queued", Number(body.position) || 1);
else if (body.state === "converting") onProgress && onProgress(100, server, "converting",body.conversionPercent);
else if (body.state === "saving") onProgress && onProgress(100, server, "saving");
else onProgress && onProgress(100, server, "processing");
wait = body.state === "queued" ? 4000 : 3000;
} else if (response.status === 404 && body && body.state === "unknown") {
if (!unknownSince) unknownSince = Date.now();
// After a proxy error the server may still be reading the video, so be patient then.
const patience = seenOnServer ? 10000 : (uncertain ? 30000 : 12000);
if (Date.now() - unknownSince > patience) {
const lost = new Error("The server no longer has this upload (it probably restarted).");
lost.lost = true;
throw lost;
}
wait = 2500;
} else if (body && body.pending === false) {
const failed = new Error(body.error || "The server could not process this video.");
failed.permanent = body.retryable === false;
failed.serverFailure = true;
throw failed;
} else {
contactErrors++;
}
} catch (error) {
if (error.lost || error.serverFailure) throw error;
contactErrors++;
console.warn("ThoVid: upload status check failed; will retry:", server, error.message);
}
if (contactErrors >= 45) {
const gone = new Error("Lost contact with " + server + " while it was processing the video.");
gone.lost = true;
throw gone;
}
await thovidSleep(wait);
}
throw new Error("Timed out waiting for " + server + " to finish processing the video.");
}

async function uploadToAvailableServer(form, onProgress) {
const servers = [...new Set(UPLOAD_SERVERS.map(url => String(url).replace(/\/+$/, "")))];
const video = form.get("video");
const fileSize = video && typeof video.size === "number" ? video.size : 0;
let uploadId = String(form.get("uploadId") || "");
if (!uploadId) {
uploadId = (window.crypto && typeof window.crypto.randomUUID === "function")
? window.crypto.randomUUID()
: Date.now().toString(36) + "-" + Math.random().toString(36).slice(2) + "-" + Math.random().toString(36).slice(2);
form.set("uploadId", uploadId);
}

const failures = new Map();        // server -> number of failed attempts
const startedAt = Date.now();
let busyWaitedMs = 0;
let lastError = null;

while (Date.now() - startedAt < THOVID_UPLOAD_MAX_WAIT_MS) {
const candidates = servers.filter(server => (failures.get(server) || 0) < 2);
if (!candidates.length) break;

if (onProgress) onProgress(0, candidates[0], "connecting");
console.log("ThoVid: checking which upload server can take the video now:", candidates);
const prior=form.tvResume&&tvRead(form.tvResume,null)
let preferred=null
if(prior&&candidates.includes(prior.server)&&!failures.has(prior.server)){
 preferred=await probeThoVidUploadServer(prior.server,uploadId,fileSize)
}
const {picked,sawBusy}=preferred?.usable?{picked:preferred}:await thovidPickUploadServer(candidates,uploadId,fileSize);

if (!picked) {
// Nothing reachable, or everything is full. The video has NOT been sent anywhere.
if (busyWaitedMs >= 10 * 60 * 1000) {
lastError = lastError || new Error(sawBusy ? "All upload servers are busy." : "No upload server could be reached.");
break;
}
if (onProgress) onProgress(0, null, sawBusy ? "busy" : "connecting");
await thovidSleep(15000);
busyWaitedMs += 15000;
continue;
}

const server = picked.server;
try {
let uncertain = false;
if (!picked.capacity.resume) {
if (onProgress) onProgress(0, server, "sending");
try {
if(picked.capacity.chunkSize===4194304&&currentUser&&fileSize>4194304)await tvSendParts(server,form,uploadId,onProgress,picked.capacity.chunkSize);else await thovidSendUploadBody(server, form, uploadId, onProgress);
} catch (sendError) {
if (sendError.permanent || sendError.definite) throw sendError;
if (!sendError.bodySent) throw sendError;   // never fully sent: safe to try elsewhere
uncertain = true;                           // fully sent, answer lost (502...): ask the server
console.warn("ThoVid: upload response lost after the video was sent; checking status instead of re-sending:", server, sendError.message);
if (onProgress) onProgress(100, server, "checking");
}
}
const data = await thovidWaitForUploadJob(server, uploadId, onProgress, uncertain);
console.log("ThoVid: upload succeeded on", server);
if (onProgress) onProgress(100, server, "complete");
return { data, server };
} catch (error) {
lastError = error;
console.error("ThoVid: upload server failed:", server, error.message);
if (error.permanent) throw error;
failures.set(server, (failures.get(server) || 0) + 1);
if(form.tvResume&&tvRead(form.tvResume,null)?.server===server&&!error.bodySent&&!error.definite&&failures.get(server)===1&&!form.tvRetried){
 form.tvRetried=true
 if(navigator.onLine===false)await new Promise(resolve=>window.addEventListener("online",resolve,{once:true}))
 await thovidSleep(1200)
 const retry=await probeThoVidUploadServer(server,uploadId,fileSize)
 if(retry.usable)failures.delete(server)
}
if (error.busy) {
busyWaitedMs += 5000;
await thovidSleep(5000);
}
}
}

throw new Error("Upload failed on all " + servers.length + " configured servers. Last error: " +
(lastError ? lastError.message : "Unknown error."));
}

const NO_THUMBNAIL="data:image/svg+xml;charset=UTF-8,"+encodeURIComponent('<svg xmlns="http://www.w3.org/2000/svg" width="160" height="90"><rect width="160" height="90" fill="#ddd"/><text x="80" y="48" text-anchor="middle" font-family="Arial,sans-serif" font-size="14" fill="#555">No Thumbnail</text></svg>');

function loadThumbnailWithServerFallback(img,video){
img.loading="lazy";img.decoding="async";
const thumbnailId = String(video?.thumbnailFileId || "").trim();
const savedThumbnail = String(video?.thumbnail || "").trim();
const candidates = [];

// Prefer embedded or non-Drive image URLs. Old Drive URLs are routed
// through our proxy so a deleted image receives a clean placeholder.
const savedIsDriveUrl = /^https?:\/\/(drive\.google\.com|drive\.usercontent\.google\.com)\//i.test(savedThumbnail);
// Try the saved image URL first, including the public Google Drive URL.
// This avoids depending on a particular Render server for normal thumbnails.
if (savedThumbnail) candidates.push(savedIsDriveUrl?savedThumbnail.replace(/sz=w[0-9]+/,"sz=w"+(tvRead("saver",false)||innerWidth<600?240:480)):savedThumbnail);

if (thumbnailId) {
const bases = [...new Set([
video?.serverBase,
...(Array.isArray(UPLOAD_SERVERS) ? UPLOAD_SERVERS : [])
].filter(Boolean).map(value => String(value).replace(/\/$/, "")))];
for (const base of bases) {
const proxy = base + "/thumbnail/" + encodeURIComponent(thumbnailId)+"?w="+(tvRead("saver",false)||innerWidth<600?240:480);
if (!candidates.includes(proxy)) candidates.push(proxy);
}
}

// A green Premium label is shown on the thumbnail without hiding the card.
if (video?.premiumOnly === true) {
const card = img.closest(".video");
if (card && !card.querySelector(".thovid-premium-badge")) {
card.style.position = "relative";
const badge = document.createElement("span");
badge.className = "thovid-premium-badge";
badge.textContent = "PREMIUM USERS ONLY";
card.appendChild(badge);
}
}

// Reuse the last successful public thumbnail URL so the HTTP cache can serve it.
const cacheKey="tv:thumb:"+thumbnailId+":"+(tvRead("saver",false)||innerWidth<600?240:480);
if(thumbnailId&&candidates.length>1){
try{
const preferred=candidates.indexOf(localStorage.getItem(cacheKey));
if(preferred>0)candidates.unshift(...candidates.splice(preferred,1));
}catch{}
}
let candidateIndex = 0;
img.onload=()=>{
const url=candidates[candidateIndex];
if(!thumbnailId||!url||url.length>512||!UPLOAD_SERVERS.some(base=>url.startsWith(base+"/thumbnail/")))return;
try{if(localStorage.getItem(cacheKey)!==url)localStorage.setItem(cacheKey,url)}catch{}
};
img.onerror = () => {
candidateIndex++;
if (candidateIndex < candidates.length) {
img.src = candidates[candidateIndex];
} else {
img.onerror = null;
img.src = NO_THUMBNAIL;
}
};
img.src = candidates.length ? candidates[0] : NO_THUMBNAIL;
}

const NO_PROFILE="data:image/svg+xml;charset=UTF-8,"+encodeURIComponent('<svg xmlns="http://www.w3.org/2000/svg" width="80" height="80"><rect width="80" height="80" fill="#ddd"/><circle cx="40" cy="31" r="14" fill="#999"/><path d="M15 70c3-16 12-24 25-24s22 8 25 24" fill="#999"/></svg>');
function channelArtworkImageUrl(channel,kind="profile"){
if(!channel||typeof channel!=="object")return kind==="profile"?NO_PROFILE:"";
const fileId=String(channel[kind==="profile"?"profilePicDriveFileId":"bannerDriveFileId"]||"").trim();
if(/^[A-Za-z0-9_-]{10,}$/.test(fileId))return "https://drive.google.com/thumbnail?id="+encodeURIComponent(fileId)+"&sz="+(kind==="profile"?"w512-h512":"w1600-h600");
const saved=String(kind==="profile"?(channel.profilePic||channel.profilePicture||channel.avatar||""):(channel.banner||channel.bannerUrl||"")).trim();
return saved||(kind==="profile"?NO_PROFILE:"");
}


const firebaseApp=initializeApp(firebaseConfig);
const auth=getAuth(firebaseApp);
// Always keep ThoVid sign-ins on this browser/device until the user explicitly logs out.
// This also replaces any older session-only persistence setting saved by a previous build.
try{
await setPersistence(auth,browserLocalPersistence);
console.info("ThoVid: Firebase auth persistence set to LOCAL.");
}catch(persistenceError){
console.error("ThoVid: could not enable persistent sign-in:",persistenceError);
}
const db=getDatabase(firebaseApp);

// Realtime global timer. Firebase onValue broadcasts admin changes to every
// connected client without a page refresh. The banner is only visible on Home.
let globalTimerInterval=null;
let globalTimerData=null;
function timerShouldBeVisible(){
const homeTab=document.getElementById("nav-home");
const app=document.getElementById("app");
if(!homeTab||!homeTab.classList.contains("active")||!app||getComputedStyle(app).display==="none")return false;
const otherViews=[
"video-view","channel-view","mod-view","ban-view","dashboard-view",
"settings-view","playlist-view","games-view","game-player-view",
"trendly-view","live-stream-view"
];
return !otherViews.some(id=>{
const el=document.getElementById(id);
return el&&getComputedStyle(el).display!=="none";
});
}
function renderGlobalTimerVisibility(){
const banner=document.getElementById("site-timer-banner");
if(!banner)return;
banner.style.display=globalTimerData&&timerShouldBeVisible()?"block":"none";
}
async function loadAdminAccessList(){
const host=document.getElementById("admin-admin-list");if(!host||!isAdmin)return;host.textContent="Loading admins...";
try{
const snap=await get(ref(db,"admins"));const data=snap.val()||{};const ids=Object.keys(data).filter(uid=>data[uid]===true);host.replaceChildren();
if(!ids.length){host.textContent="No additional admins.";return}
for(const uid of ids){
let email=uid;try{const u=await get(ref(db,"users/"+uid));email=u.val()?.email||uid}catch{}
const row=document.createElement("div");row.style.cssText="display:flex;align-items:center;justify-content:space-between;gap:8px;padding:6px 0;border-top:1px solid #ddd";
const label=document.createElement("span");label.textContent=email;
const removeBtn=document.createElement("button");removeBtn.type="button";removeBtn.textContent="Remove";
removeBtn.onclick=async()=>{if(!isAdmin)return;removeBtn.disabled=true;try{await remove(ref(db,"admins/"+uid));showMessage("Admin access removed.");await loadAdminAccessList()}catch(error){removeBtn.disabled=false;showMessage("Could not remove admin: "+error.message)}};
row.append(label,removeBtn);host.append(row);
}
}catch(error){host.textContent="Could not load admins: "+error.message}
}
document.getElementById("admin-add-admin")?.addEventListener("click",async()=>{
if(!isAdmin)return showMessage("Only an administrator can add admins.");
const email=normalizeEmail(document.getElementById("admin-admin-email").value);if(!email)return showMessage("Enter the user's email address.");
const button=document.getElementById("admin-add-admin");button.disabled=true;
try{
const user=await findUserByEmail(email);if(!user)return showMessage("That person must sign in to ThoVid at least once first.");
if(user.uid===currentUser.uid)return showMessage("You already have admin access.");
await set(ref(db,"admins/"+user.uid),true);document.getElementById("admin-admin-email").value="";
showMessage("Admin access granted.");await loadAdminAccessList();
}catch(error){console.error("Admin grant failed:",error);showMessage("Could not grant admin access. Check Firebase rules for the admins path: "+error.message)}
finally{button.disabled=false}
});


function applyGlobalTimer(data){
const banner=document.getElementById("site-timer-banner");
const count=document.getElementById("site-timer-count");
const msg=document.getElementById("site-timer-message");
if(globalTimerInterval){clearInterval(globalTimerInterval);globalTimerInterval=null;}
globalTimerData=data&&typeof data==="object"&&Number.isFinite(Number(data.endAt))&&Number(data.endAt)>0?data:null;
const adminPanel=document.getElementById("admin-panel");
const adminDate=document.getElementById("admin-timer-datetime");
const adminMessage=document.getElementById("admin-timer-message");
const adminSize=document.getElementById("admin-timer-size");
const active=document.activeElement;
const adminEditingTimer=active===adminDate||active===adminMessage||active===adminSize;
if(adminPanel&&adminPanel.style.display!=="none"&&!adminEditingTimer&&adminDate&&adminMessage&&adminSize){
if(globalTimerData){
const localDate=new Date(Number(globalTimerData.endAt)-new Date().getTimezoneOffset()*60000);
adminDate.value=localDate.toISOString().slice(0,16);
adminMessage.value=typeof globalTimerData.message==="string"?globalTimerData.message:"";
adminSize.value=["small","medium","title"].includes(globalTimerData.size)?globalTimerData.size:"small";
}else{
adminDate.value="";
adminMessage.value="";
adminSize.value="small";
}
}
if(!globalTimerData){
if(count)count.textContent="";
if(msg)msg.textContent="";
if(banner)banner.style.display="none";
return;
}
msg.textContent=typeof globalTimerData.message==="string"?globalTimerData.message:"";
msg.style.fontSize=globalTimerData.size==="title"?"26px":globalTimerData.size==="medium"?"18px":"14px";
msg.style.fontWeight=globalTimerData.size==="title"?"bold":"normal";
const tick=()=>{
const left=Math.max(0,Number(globalTimerData.endAt)-Date.now());
const sec=Math.floor(left/1000);
const d=Math.floor(sec/86400);
const h=Math.floor(sec%86400/3600);
const m=Math.floor(sec%3600/60);
const ss=sec%60;
count.textContent=(d?d+"d ":"")+String(h).padStart(2,"0")+":"+String(m).padStart(2,"0")+":"+String(ss).padStart(2,"0");
renderGlobalTimerVisibility();
};
tick();
// Keep ticking after zero so page navigation always recalculates visibility.
globalTimerInterval=setInterval(tick,1000);
}
onValue(ref(db,"siteContent/betaLabel"),snap=>{
const value=snap.val();
if(typeof value==="string")document.getElementById("thovid-beta").textContent=value;
},error=>console.error("Could not load the live ThoVid label:",error));
onValue(ref(db,"siteContent/globalTimer"),snap=>applyGlobalTimer(snap.val()),error=>{
console.error("Could not load the live ThoVid timer. Check Firebase read rules for siteContent/globalTimer:",error);
});
function launchBalloons(){for(let i=0;i<45;i++){const b=document.createElement("div");b.className="balloon";b.style.left=Math.random()*100+"vw";b.style.backgroundColor=["#f44336","#2196f3","#ffeb3b","#4caf50","#9c27b0","#ff9800"][Math.floor(Math.random()*6)];b.style.animationDelay=Math.random()*1.3+"s";document.body.appendChild(b);setTimeout(()=>b.remove(),6500);}}
function launchSnow(){const layer=document.createElement("div");layer.className="thovid-snow-layer";layer.setAttribute("aria-hidden","true");document.body.appendChild(layer);for(let i=0;i<85;i++){const flake=document.createElement("span");flake.className="thovid-snowflake";flake.textContent=Math.random()>.65?"❄":"•";flake.style.left=Math.random()*100+"vw";flake.style.fontSize=(8+Math.random()*15)+"px";flake.style.opacity=(.35+Math.random()*.65).toFixed(2);flake.style.animationDuration=(5+Math.random()*8)+"s";flake.style.animationDelay=(-Math.random()*10)+"s";layer.appendChild(flake);}setTimeout(()=>layer.remove(),16000);}

// Realtime balloon broadcasts: all connected clients listen to this Firebase node.
let balloonEventInitialized=false, lastBalloonEventId=null;
onValue(ref(db,"siteContent/balloonEvent"),snap=>{const event=snap.val();if(!balloonEventInitialized){balloonEventInitialized=true;lastBalloonEventId=event&&event.id||null;return;}if(event&&event.id&&event.id!==lastBalloonEventId){lastBalloonEventId=event.id;launchBalloons();}},error=>console.error("Balloon broadcast listener error:",error));
let snowEventInitialized=false,lastSnowEventId=null;
onValue(ref(db,"siteContent/snowEvent"),snap=>{const event=snap.val();if(!snowEventInitialized){snowEventInitialized=true;lastSnowEventId=event&&event.id||null;return;}if(event&&event.id&&event.id!==lastSnowEventId){lastSnowEventId=event.id;launchSnow();}},error=>console.error("Snow broadcast listener error:",error));

const $=id=>{
const existing=document.getElementById(id);

if(existing)return existing;

console.warn("ThoVid: Missing element #"+id);

let el;

if(
id==="video-player"
){
el=document.createElement("video");
el.controls=true;
el.preload="metadata";
}
else if(
id==="game-frame"
){
el=document.createElement("iframe");
el.src="about:blank";
}
else if(
id==="dashboard-views-canvas"
){
el=document.createElement("canvas");
}
else if(
id.includes("input")||
id.includes("email")||
id.includes("password")||
id.includes("name")||
id.includes("url")||
id.includes("search")||
id.includes("reason")||
id.includes("days")||
id.includes("target")
){
el=document.createElement("input");
}
else{
el=document.createElement("div");
}

el.id=id;
el.style.display="none";

document.body.appendChild(el);

return el;
};

const todayForBirthDate=new Date();
const birthDateMax=todayForBirthDate.getFullYear()+"-"+String(todayForBirthDate.getMonth()+1).padStart(2,"0")+"-"+String(todayForBirthDate.getDate()).padStart(2,"0");
$("settings-birth-date").max=birthDateMax;

const ADMIN_EMAIL="thomaxthan4@gmail.com";

let currentUser=null;
function tvTop(id){
const reset=()=>{window.scrollTo?.(0,0);document.getElementById(id)?.scrollTo?.(0,0)};
reset();requestAnimationFrame(reset);
}

const tvNode=(tag,label="")=>Object.assign(document.createElement(tag),{textContent:label});
function tvButton(label,action){
const b=tvNode("button",label);b.type="button";
b.onclick=async e=>{e.stopPropagation();b.disabled=true;try{await action(b)}catch(err){showMessage(err.message)}finally{b.disabled=false}};
return b;
}
function tvSyncBlocks(){
if(!currentUser)return;
const uid=currentUser.uid;
get(ref(db,"users/"+uid+"/blockedChannels")).then(snap=>{
if(uid===currentUser?.uid&&snap.exists())tvSave("blocks",Object.keys(snap.val()).filter(k=>snap.val()[k]===true));
}).catch(()=>{});
}
const tvKey=k=>"tv:"+ (currentUser?.uid||"guest")+":"+k;
function tvRead(k,fallback=[]){try{return JSON.parse(localStorage.getItem(tvKey(k)))??fallback}catch{return fallback}}
function tvSave(k,v){try{localStorage.setItem(tvKey(k),JSON.stringify(v))}catch{}}
function tvBlocked(uid){return !!uid&&tvRead("blocks").includes(uid)}
function tvBusy(){
const bar=$("tv-progress");
bar.classList.remove("busy");void bar.offsetWidth;bar.classList.add("busy");
clearTimeout(bar.timer);bar.timer=setTimeout(()=>bar.classList.remove("busy"),12000);
}
function tvReady(){$("tv-progress")?.classList.remove("busy")}
const tvChannelCache=new Map();
function tvChannels(){
const old=tvChannelCache.get("all");
if(old&&old.until>Date.now())return old.data;
const data=get(ref(db,"channels")).catch(e=>{tvChannelCache.delete("all");throw e});
tvChannelCache.set("all",{until:Date.now()+30000,data});return data;
}
const tvHealthCache=new Map();
function tvProbe(server){
const previous=tvHealthCache.get(server);
if(previous&&previous.until>Date.now())return previous.promise;
const entry={until:Date.now()+65000};
entry.promise=thovidFetchJson(server+"/health",60000).then(({response,body})=>response.ok&&body?.ok?body:null).catch(()=>null).then(info=>{
entry.until=Date.now()+(info?30000:5000);
return info;
});
tvHealthCache.set(server,entry);
return entry.promise;
}
async function tvRequest(route,data){
const viewing=route==="/video-view";
if(!currentUser&&!viewing)throw Error("Please sign in.");
const token=await currentUser?.getIdToken();
const gif=route==="/comment-gif";
const playerAd=route.startsWith("/thovid-ads/");
const servers=[...new Set(UPLOAD_SERVERS)];
const headers=token?{Authorization:"Bearer "+token}:{};
headers["Content-Type"]=gif?"image/gif":"application/json";
if(route==="/thovid-ads/request")data={...data,operationId:crypto.randomUUID()};
const body=gif?data:JSON.stringify(data);
// Probe in parallel so an offline host cannot hold up every backup.
// Only send the actual operation to one host at a time.
const results=[];
const probes=servers.map((server,i)=>tvProbe(server).then(info=>{results[i]=info}));
const pending=new Set(servers.keys());
let last;
while(pending.size){
await Promise.race([...pending].map(i=>probes[i]));
for(const i of pending){
if(results[i]===undefined)continue;
pending.delete(i);
const info=results[i];
if(!info||viewing&&!info.videoViews||route==="/studio-tools"&&!info.studioTools||playerAd&&!info.playerAdsV2)continue;
let response,result;
try{
response=await fetch(servers[i]+route,{method:"POST",headers,body,signal:AbortSignal.timeout(25000)});
result=await response.json().catch(()=>null);
}catch{continue}
if(response.ok&&(gif?result?.image:result?.success))return result;
if(gif&&response.status===413)throw Error("GIF is too large after compression. Try a shorter animation.");
if(result?.error)last=result.error;
if(result&&[400,401,403,409,413,422].includes(response.status))throw Error(last||"Request declined.");
}
}
throw Error(last||"No available server supports this action right now. Please try later.");
}
const tvAction=(action,id,key,value)=>tvRequest("/social/action",{action,id,key,value});
async function tvSendParts(server,form,id,onProgress,size){
const file=form.get("video");
let offset=0;
if(form.tvResume){
const prior=tvRead(form.tvResume,null)
if(prior?.server===server&&prior.id===id){
const check=await fetch(server+"/upload/offset?id="+encodeURIComponent(id)+"&size="+file.size,{headers:{Authorization:"Bearer "+await currentUser.getIdToken()},signal:AbortSignal.timeout(12000)})
if(check.ok&&check.headers.get("content-type")?.includes("application/json"))offset=(await check.json()).offset
}
tvSave(form.tvResume,{id,server})
}
while(offset<file.size){
for(let retry=0;;retry++){
try{
const r=await fetch(server+"/upload/part?id="+encodeURIComponent(id)+"&size="+file.size+"&offset="+offset,{method:"POST",body:file.slice(offset,offset+size,"application/octet-stream"),headers:{Authorization:"Bearer "+await currentUser.getIdToken()},signal:AbortSignal.timeout(120000)});
if(!r.ok)throw Error("Chunk upload failed ("+r.status+")");
const next=(await r.json()).offset;
if(!Number.isSafeInteger(next)||next>file.size||next<Math.min(file.size,offset+size))throw Error("Invalid upload position");
offset=next;break;
}catch(e){if(retry>=2)throw e;await new Promise(done=>setTimeout(done,1000*(retry+1)))}
}
onProgress?.(99*offset/file.size,server,"sending");
}
const body=new FormData();
for(const [k,v] of form)if(k!=="video")body.append(k,v);
body.set("name",file.name);
const r=await fetch(server+"/upload?parts=1",{method:"POST",body,headers:{Authorization:"Bearer "+await currentUser.getIdToken(),"X-ThoVid-Upload-Id":id},signal:AbortSignal.timeout(90000)}).catch(e=>{e.bodySent=true;throw e});
if(!r.ok)throw Object.assign(Error("Upload assembly failed ("+r.status+")"),{bodySent:r.status>=500});
}
async function tvImage(file,width=720){
const img=await createImageBitmap(file);
const canvas=tvNode("canvas"),scale=Math.min(1,width/Math.max(img.width,img.height));
canvas.width=Math.max(1,Math.round(img.width*scale));canvas.height=Math.max(1,Math.round(img.height*scale));
canvas.getContext("2d").drawImage(img,0,0,canvas.width,canvas.height);img.close();
return canvas.toDataURL("image/jpeg",.78);
}
// GIF89a with one RGB332 palette. Each frame gets an independent LZW dictionary.
function tvGifFrame(bytes,rgba,w,h,delay){
bytes.push(33,249,4,9,delay&255,delay>>8,0,0,44,0,0,0,0,w,0,h,0,0,8);
const dict=new Map(),block=[];
let bits=0,count=0,next=258,width=9;
function flush(){bytes.push(block.length,...block);block.length=0}
function emit(code){
bits|=code<<count;count+=width;
while(count>=8){
block.push(bits&255);bits>>>=8;count-=8;
if(block.length===255)flush();
}
if(next===(1<<width)&&width<12)width++;
}
emit(256);
let prefix=-1;
for(let i=0;i<rgba.length;i+=4){
const color=rgba[i+3]<128?0:((rgba[i]&224)|((rgba[i+1]>>3)&28)|(rgba[i+2]>>6))||1;
if(prefix<0){prefix=color;continue}
const key=prefix*256+color,match=dict.get(key);
if(match!==undefined){prefix=match;continue}
emit(prefix);
if(next<4096)dict.set(key,next++);
else{emit(256);dict.clear();next=258;width=9}
prefix=color;
}
emit(prefix);emit(257);
if(count)block.push(bits&255);
if(block.length)flush();
bytes.push(0);
}
function tvEncodeGif(frames,w,h){
const bytes=[71,73,70,56,57,97,w,0,h,0,247,0,0];
for(let i=0;i<256;i++)bytes.push(Math.round((i>>5)*255/7),Math.round(((i>>2)&7)*255/7),i===1?0:(i&3)*85);
bytes.push(33,255,11,...new TextEncoder().encode("NETSCAPE2.0"),3,1,0,0,0);
for(const frame of frames){
tvGifFrame(bytes,frame.pixels,w,h,frame.delay);
if(bytes.length>=150000)return null;
}
return new Uint8Array([...bytes,59]);
}
// Older browsers lack ImageDecoder. Decode frames incrementally with a bounded
// pixel budget, compositing transparent patches and applying GIF disposal.
function tvGifReader(data,w,h){
const bytes=new Uint8Array(data);
let offset=13,delay=10,transparent=-1,disposal=0,work=0;
const canvas=tvNode("canvas");
canvas.width=w;canvas.height=h;
const ctx=canvas.getContext("2d",{willReadFrequently:true});
function check(ok){if(!ok)throw Error("Invalid or overly complex GIF")}
function take(n){const start=offset;offset+=n;check(offset<=bytes.length);return bytes.subarray(start,offset)}
function byte(){check(offset<bytes.length);return bytes[offset++]}
function word(){return byte()+(byte()<<8)}
function palette(flags){return flags&128?take(6<<(flags&7)):null}
const globalPalette=palette(bytes[10]);
function blocks(){
const start=offset;
let length=0;
for(let n;n=byte();){take(n);length+=n}
const result=new Uint8Array(length);
let p=start;
for(let i=0;i<length;){const n=bytes[p++];result.set(bytes.subarray(p,p+n),i);p+=n;i+=n}
return result;
}
function unpack(min,src,size){
check(min>=2&&min<=8);
const clear=1<<min,end=clear+1,out=new Uint8Array(size);
const prefix=new Uint16Array(4096),suffix=new Uint8Array(4096),stack=new Uint8Array(4097);
let width=min+1,next=end+1,prev=-1,first=0,pos=0,bit=0;
while(pos<size){
check(bit+width<=src.length*8);
const i=bit>>3,code=((src[i]|src[i+1]<<8|src[i+2]<<16)>>>(bit&7))&((1<<width)-1);
bit+=width;
if(code===clear){width=min+1;next=end+1;prev=-1;continue}
check(code!==end&&code<=next);
let value=code,n=0;
if(code===next){check(prev>=0);stack[n++]=first;value=prev}
while(value>=clear){check(value>end&&value<next&&n<4096);stack[n++]=suffix[value];value=prefix[value]}
stack[n++]=first=value;
check(n+pos<=size);
while(n)out[pos++]=stack[--n];
if(prev>=0&&next<4096){
prefix[next]=prev;suffix[next++]=first;
if(next===(1<<width)&&width<12)width++;
}
prev=code;
}
return out;
}
return function*(){
while(offset<bytes.length){
const marker=byte();
if(marker===59)return;
if(marker===33){
const kind=byte(),ext=blocks();
if(kind===249&&ext.length===4){
delay=(ext[1]+256*ext[2])||10;transparent=ext[0]&1?ext[3]:-1;disposal=(ext[0]>>2)&7;
}
continue;
}
check(marker===44);
const x=word(),y=word(),width=word(),height=word(),flags=byte();
work+=w*h;
check(width&&height&&x+width<=w&&y+height<=h&&work<=100000000);
const colors=palette(flags)||globalPalette;
check(colors);
const indices=unpack(byte(),blocks(),width*height);
const patch=ctx.getImageData(x,y,width,height),pixels=patch.data;
const restore=disposal===3?ctx.getImageData(x,y,width,height):null;
let k=0;
for(const [start,step] of flags&64?[[0,8],[4,8],[2,4],[1,2]]:[[0,1]]){
for(let row=start;row<height;row+=step){
for(let p=row*width*4,stop=p+width*4;p<stop;p+=4){
const color=indices[k++];
if(color===transparent)continue;
check(color*3+2<colors.length);
pixels[p]=colors[color*3];pixels[p+1]=colors[color*3+1];pixels[p+2]=colors[color*3+2];pixels[p+3]=255;
}
}
}
ctx.putImageData(patch,x,y);
yield {image:canvas,delay};
if(disposal===2)ctx.clearRect(x,y,width,height);
if(restore)ctx.putImageData(restore,x,y);
delay=10;transparent=-1;disposal=0;
}
}();
}
async function tvLocalGif(file,width,height,native=!!globalThis.ImageDecoder){
const data=await file.arrayBuffer();
let decoder;
try{
if(native){
decoder=new ImageDecoder({type:"image/gif",data,preferAnimation:true});
await decoder.tracks.ready;
}
const reader=native?null:tvGifReader(data,width,height);
const total=native?decoder.tracks.selectedTrack.frameCount:400;
if(!total)return null;
const canvas=tvNode("canvas"),ctx=canvas.getContext("2d",{willReadFrequently:true});
const scale=Math.min(1,180/Math.max(width,height));
canvas.width=Math.max(1,Math.round(width*scale));canvas.height=Math.max(1,Math.round(height*scale));
const samples=[];
let time=0;
for(let i=0;i<Math.min(total,400)&&time<800;i++){
if(!native&&i%8===0)await new Promise(resolve=>setTimeout(resolve,0));
const frame=native?await decoder.decode({frameIndex:i}):reader.next().value;
if(!frame)break;
const {image}=frame;
try{
if(i<2||time-samples.at(-1).start>=10){
ctx.clearRect(0,0,canvas.width,canvas.height);
ctx.drawImage(image,0,0,canvas.width,canvas.height);
samples.push({start:time,data:ctx.getImageData(0,0,canvas.width,canvas.height)});
}
time+=Math.max(2,frame.delay||Math.round((image.duration||100000)/10000));
}finally{if(native)image.close()}
}
if(!samples.length)return null;
const small=tvNode("canvas"),draw=small.getContext("2d",{willReadFrequently:true});
for(const [size,step] of [[180,10],[120,14],[84,18],[52,25]]){
const ratio=Math.min(1,size/Math.max(canvas.width,canvas.height));
const w=small.width=Math.max(1,Math.round(canvas.width*ratio));
const h=small.height=Math.max(1,Math.round(canvas.height*ratio));
const frames=[];
for(const {start,data} of samples){
if(frames.length&&start-frames.at(-1).start<step&&samples.length>2)continue;
ctx.putImageData(data,0,0);
draw.clearRect(0,0,w,h);draw.drawImage(canvas,0,0,w,h);
if(frames.length)frames.at(-1).delay=start-frames.at(-1).start;
frames.push({start,pixels:draw.getImageData(0,0,w,h).data,delay:Math.max(2,Math.min(time,800)-start)});
}
const encoded=tvEncodeGif(frames,w,h);
if(encoded)return new Blob([encoded],{type:"image/gif"});
}
return null;
}catch(error){if(native)return tvLocalGif(file,width,height,false);throw error}
finally{decoder?.close()}
}
async function tvAttachment(file){
if(!file)return "";
if(!["image/jpeg","image/png","image/webp","image/gif"].includes(file.type)||file.size>3145728)throw Error("Choose a GIF, JPEG, PNG or WebP up to 3 MB.");
if(file.type==="image/gif"){
if(file.size<10)throw Error("Choose a valid GIF.");
const data=new DataView(await file.slice(0,10).arrayBuffer());
const w=data.getUint16(6,true),h=data.getUint16(8,true);
if(data.getUint32(0)!==0x47494638||![0x3761,0x3961].includes(data.getUint16(4))||!w||!h||Math.max(w,h)>1920)throw Error("Choose a valid GIF up to 1920 pixels wide and tall.");
const ready=file.size<=150000&&Math.max(w,h)<=1200?file:await tvLocalGif(file,w,h).catch(()=>null);
if(ready)return new Promise((ok,fail)=>{const reader=new FileReader();reader.onload=()=>ok(reader.result);reader.onerror=()=>fail(Error("Could not read this GIF."));reader.readAsDataURL(ready)});
return (await tvRequest("/comment-gif",file)).image;
}
let image=await tvImage(file,480);
if(image.length>240000)image=await tvImage(file,320);
if(image.length>240000)throw Error("Choose a smaller image.");
return image;
}
async function tvMentions(text,context){
const names=new Set([...text.matchAll(/(?:^|\s)@([\w.-]{1,48})/g)].map(m=>m[1].replace(/\.+$/,"").toLowerCase()));
if(!names.size)return;
const notified=new Set();
for(const [id,c] of Object.entries((await tvChannels()).val()||{})){
if(!names.has(String(c.username||"").replace(/^@/,"").toLowerCase())||channelIsUnavailable(c)||!c.ownerId||notified.has(c.ownerId)||tvBlocked(c.ownerId))continue;
notified.add(c.ownerId);
await createNotification(c.ownerId,{type:"mention",title:"You were mentioned",message:text.slice(0,240),...context});
if(notified.size>=5)break;
}
}
function tvRich(el,text){
el.replaceChildren();
for(const token of String(text||"").split(/(@[\w.-]+|https?:\/\/[^\s<>]+)/g)){
if(/^https?:\/\//.test(token)){
const link=tvNode("a",token);link.href=token;link.target="_blank";link.rel="noopener noreferrer nofollow ugc";el.append(link);
}else if(token.startsWith("@")&&token.length>1){
const a=tvNode("a",token);a.href="/search="+encodeURIComponent(token.slice(1))+"?mode=channels";el.append(a);
}else el.append(token);
}
}
function tvPoll(host,id,key,post){
if(!Array.isArray(post.choices))return;
const votes=Object.values(post.votes||{}),group=tvNode("div");
group.className="tv-poll";
post.choices.slice(0,6).forEach((choice,i)=>{
const count=votes.filter(v=>v===i).length;
const btn=tvButton((post.votes?.[currentUser?.uid]===i?"✓ ":"")+String(choice)+" ("+count+")",async()=>{
await tvAction("vote",id,key,i);
post.votes={...post.votes,[currentUser.uid]:i};group.remove();tvPoll(host,id,key,post);
});
group.append(btn);
});
group.append(tvNode("small",votes.length+" votes"));host.append(group);
}
window.tvPost=(host,id,key,p,body)=>{tvRich(body,p.text);tvPoll(host,id,key,p);host.append(tvButton("Report post",()=>openReport("post",{channelId:id,postId:key})))};
let tvCommentOwner="";
function tvComment(c,id,videoId,div,text,buttons){
if(tvBlocked(c.uid)){div.hidden=true;div.style.display="none";return}
if(tvPinned===id)div.prepend(tvNode("strong","Pinned by creator"));
if(currentUser?.uid===tvCommentOwner)buttons.append(tvButton(tvPinned===id?"Unpin":"Pin",async()=>{
await update(ref(db,"videos/"+videoId),{pinnedCommentId:tvPinned===id?null:id});
}));
tvRich(text,c.text);
if(typeof c.attachment==="string"&&/^data:image\/(gif|jpeg);base64,[a-zA-Z0-9+/=]+$/.test(c.attachment)){
const img=tvNode("img");img.alt="Comment attachment";img.className="tv-attachment";img.loading="lazy";
if(tvRead("saver",false)&&c.attachment.startsWith("data:image/gif"))text.append(tvButton("Show GIF",b=>{img.src=c.attachment;b.replaceWith(img)}));
else{img.src=c.attachment;text.append(img)}
}
buttons.append(tvButton("Report",()=>openReport("comment",{videoId,commentId:id})));
if(c.creatorHeart===true)buttons.append(tvNode("strong","♥ Creator "));
if(currentUser&&currentUser.uid===tvCommentOwner)buttons.append(tvButton(c.creatorHeart?"Remove heart":"♡ Heart",()=>tvAction("heart",videoId,id,!c.creatorHeart)));
}
function tvChannelTools(id,c,keys,videos,host){
document.getElementById("tv-channel-tools")?.remove();
const pane=tvNode("section");pane.id="tv-channel-tools";
document.getElementById("channel-block-btn")?.remove();
if(keys.length){
const search=tvNode("input");search.type="search";search.placeholder="Search this channel";
search.setAttribute("aria-label","Search videos on this channel");
const status=tvNode("span");status.setAttribute("role","status");
search.oninput=()=>{
const term=search.value.trim().toLowerCase();
let count=0;
const tab=document.querySelector("[data-channel-tab].active")?.dataset.channelTab;
const cards=tab==="series"?[]:[...host.querySelectorAll(".video")];
if(tab==="home"||tab==="series")cards.push(...$("channel-series-panel").querySelectorAll(".tv-shows article"));
if(tab==="home")cards.push(...$("channel-shorts-panel").querySelectorAll(".video"));
for(const card of cards){
card.hidden=!(card.dataset.search||card.textContent.toLowerCase()).includes(term);
if(!card.hidden)count++;
}
status.textContent=term?(count?count+" result"+(count===1?"":"s"):"No results"):"";
};
pane.append(search,status);
}
if(c.ownerId!==currentUser?.uid&&c.ownerId){
const block=tvButton(tvBlocked(c.ownerId)?"Unblock channel":"Block channel",async b=>{
const was=tvBlocked(c.ownerId);tvSave("blocks",was?tvRead("blocks").filter(x=>x!==c.ownerId):[...tvRead("blocks"),c.ownerId]);
b.textContent=was?"Block channel":"Unblock channel";
if(currentUser&&/^[-\w]+$/.test(c.ownerId)){
try{
await set(ref(db,"users/"+currentUser.uid+"/blockedChannels/"+c.ownerId),was?null:true);
showMessage(was?"Channel unblocked.":"Hidden from your feed, comments, notifications and chat.");return;
}catch{}
}
showMessage(was?"Channel unblocked.":"Channel hidden from your feed, comments and chat on this device.");
});
block.id="channel-block-btn";
$("report-channel-btn").after(block);
}
if(keys.includes(c.trailerId))pane.append(tvButton("▶ Channel trailer · "+videos[c.trailerId].title,()=>openVideo(videos[c.trailerId],c.trailerId)));
for(const url of String(c.linksText||"").split(/\s+/).slice(0,5)){
try{const u=new URL(url);if(u.protocol!=="https:")continue;
const link=tvNode("a",u.hostname);link.href=u.href;link.rel="noopener noreferrer";link.target="_blank";pane.append(" ",link)}catch{}
}
if(currentUser&&c.ownerId===currentUser.uid){
const editor=tvNode("details");editor.append(tvNode("summary","Customize links"));
const links=tvNode("textarea");links.placeholder="Up to 5 HTTPS links, one per line";links.value=c.linksText||"";links.maxLength=1200;
editor.append(links,tvButton("Save channel",async()=>{
const urls=links.value.trim().split(/\s+/).filter(Boolean);
if(urls.length>5||urls.some(x=>new URL(x).protocol!=="https:"))throw Error("Enter up to five HTTPS links.");
await update(ref(db,"channels/"+id),{linksText:urls.join("\n")});tvChannelCache.clear();tvChannelTools(id,{...c,linksText:urls.join("\n")},keys,videos,host);
}));pane.append(editor);
}
if(pane.childElementCount)host.before(pane);
}
let tvCards={},tvHomeGeneration=0,tvCardsAt=0;
async function tvShelves(rows,channels){
const gen=++tvHomeGeneration,host=$("tv-shelves");host.replaceChildren();
const hidden=new Set(tvRead("blocks"));const sorted=rows.filter(x=>!hidden.has(x.video.ownerId)).sort((a,b)=>videoPublishedTimestamp(b.video)-videoPublishedTimestamp(a.video));
function shelf(title,items){
if(!items.length||gen!==tvHomeGeneration)return;
const group=tvNode("section"),grid=tvNode("div");grid.className="tv-grid";
group.append(tvNode("h2",title),grid);
for(const {video,id} of items.slice(0,4))grid.append(createVideoElement(video,id,channels));
host.append(group);
}
const games=tvRead("games");
if(games.length){
const panel=tvNode("section");panel.append(tvNode("h2","Recently Played Games"));
for(const g of games)panel.append(tvButton(g.title,async()=>{const game=(await get(ref(db,"games/"+g.id))).val();if(game&&!game.banned&&!game.terminated&&game.status!=="hidden"&&game.status!=="removed")await openGame(g.id,game);else showMessage("Game unavailable.")}));
host.append(panel);
}
const day=sorted.filter(x=>!x.video.premiumOnly).sort((a,b)=>a.id.localeCompare(b.id));
if(day.length)shelf("Video of the Day",[tvDaily(day)]);
const viewed=getViewedVideos();shelf("Unwatched Videos",sorted.filter(x=>!viewed[x.id]));
await tvDiscovery(sorted,channels,host,gen,shelf)
}
function tvEndEditor(video,mine,buttons){
const form=tvNode("details");form.append(tvNode("summary","End screen"));
const picks=[0,1].map(i=>{
const s=tvNode("select");s.add(new Option("No video",""));
for(const v of mine)if(v.id!==video.id&&!v.terminated&&!v.banned)s.add(new Option(v.title,v.id));
s.value=video.endScreens?.[i]||"";return s;
});
form.append(...picks,tvButton("Save end screen",async()=>{
const ids=[...new Set(picks.map(s=>s.value).filter(Boolean))];
await update(ref(db,"videos/"+video.id),{endScreens:ids.length?ids:null});showMessage("End screen saved.");
}));buttons.append(form);
}
function tvEndScreen(player,video,key){
if(!Array.isArray(video.endScreens))return;
const panel=tvNode("div");panel.className="tv-end";panel.hidden=true;player.parentElement.after(panel);
player.addEventListener("playing",()=>panel.hidden=true);
player.addEventListener("ended",async()=>{
panel.replaceChildren();
for(const id of video.endScreens.slice(0,2)){
if(!/^[-\w]+$/.test(id)||id===key)continue;
try{
const v=(await get(ref(db,"videos/"+id))).val();
if(!v||v.terminated||v.private||v.visibility==="private"||v.banned||v.scheduledAt>Date.now()||tvBlocked(v.ownerId)||videoHasModerationWarning(v))continue;
panel.append(tvButton("▶ "+v.title,()=>openVideo(v,id)));
}catch{}
}
panel.hidden=!player.ended||!panel.childElementCount;
});
}
async function tvPlayInline(media){
if(!media.isConnected||media.hidden)return;
try{await media.play()}catch(err){
if(err.name==="NotAllowedError"&&media.isConnected&&!media.muted){
media.muted=true;try{await media.play()}catch{}
}
}
}
let tvAdCache=null;
function tvCurrentPromotions(){
if(!tvAdCache||tvAdCache.until<Date.now()){
const promise=get(ref(db,"siteContent/thovidAds")).then(s=>s.val()||{}).catch(e=>{tvAdCache=null;throw e});
tvAdCache={promise,until:Date.now()+15000};
}
return tvAdCache.promise;
}
async function tvPreRoll(player,token,allowed,key){
if(!allowed||!player||token!==videoPageToken||window.thovidPartyActive?.())return;
try{
const ads=await tvCurrentPromotions();
const pool=Object.values(ads).filter(a=>a?.active===true&&a.inPlayer===true&&a.expiresAt>Date.now()&&a.videoId!==key&&!tvBlocked(a.ownerId)&&/^[-\w]+$/.test(a.videoId));
while(pool.length&&token===videoPageToken){
const ad=pool.splice(Math.floor(Math.random()*pool.length),1)[0];
const v=(await get(ref(db,"videos/"+ad.videoId))).val();
if(!v||!/^[-\w]+$/.test(v.driveFileId||"")||v.terminated||v.banned||v.private||["private","unlisted"].includes(v.visibility)||v.premiumOnly||v.scheduledAt>Date.now()||videoHasModerationWarning(v)||tvBlocked(v.ownerId)||!v.channelId||ad.channelId&&v.channelId!==ad.channelId)continue;
const [channelSnapshot,host]=await Promise.all([get(ref(db,"channels/"+v.channelId)),tvFirstHealthyHost()]);
const ch=channelSnapshot.val();
if(!ch||channelIsUnavailable(ch))continue;
if(!player.isConnected||token!==videoPageToken||isPremium||player.currentTime>0||player.tvAdExpired)return;
const box=tvNode("div");box.className="tv-ad";
const clip=tvNode("video");clip.playsInline=true;clip.preload="auto";clip.muted=true;
const link=tvNode("a","AD · "+(ch.name||"Channel"));link.href="/channel="+encodeURIComponent(v.channelId);link.target="_blank";link.rel="noopener";
const play=tvButton("Play ad",()=>tvPlayInline(clip));
const sound=tvButton("Unmute",()=>{clip.muted=!clip.muted;sound.textContent=clip.muted?"Unmute":"Mute"});
const delay=ad.delay===15?15:0;
const skip=tvButton("Skip ad",()=>finish(true));
const bar=tvNode("div");bar.append(link,play,sound,skip);box.append(clip,bar);
const wrap=player.parentElement;
let timer,done=false;
function finish(resume){
if(done)return;
done=true;clearTimeout(timer);player.removeEventListener("play",hold);
clip.onwaiting=clip.onpause=clip.onerror=clip.onended=clip.onplaying=null;
clip.pause();clip.removeAttribute("src");clip.load();box.remove();delete player.__thovidAdCleanup;
if(resume&&player.isConnected&&token===videoPageToken)void tvPlayInline(player);
}
function hold(){player.pause();void tvPlayInline(clip)}
function tick(){
const left=Math.ceil(delay-clip.currentTime);
skip.disabled=left>0;skip.textContent=left>0?"Skip in "+left+"s":"Skip ad";
if(clip.currentTime>=60)finish(true);
}
tick();player.__thovidAdCleanup=()=>finish(false);player.addEventListener("play",hold);
clip.onloadedmetadata=()=>{if(!(clip.duration>0&&clip.duration<=60))finish(true)};
clip.onplaying=()=>{clearTimeout(timer);play.hidden=true};
clip.onwaiting=()=>{clearTimeout(timer);timer=setTimeout(()=>finish(true),10000)};
clip.onpause=()=>play.hidden=false;
const adHosts=[...new Set([host,tvRead("play:"+v.driveFileId,null),v.serverBase,tvRead("lastVideoHost",{})?.host,...UPLOAD_SERVERS].filter(h=>UPLOAD_SERVERS.includes(h)))];
let hostIndex=0;
function tryAdHost(){
if(done)return;
clearTimeout(timer);
if(hostIndex>=adHosts.length)return finish(true);
timer=setTimeout(tryAdHost,hostIndex===0?4000:1500);
clip.src=adHosts[hostIndex++]+"/stream/"+encodeURIComponent(v.driveFileId);
void tvPlayInline(clip);
}
clip.ontimeupdate=tick;clip.onended=()=>finish(true);clip.onerror=()=>{if(clip.currentTime>0)finish(true);else tryAdHost()};
player.pause();wrap.append(box);tryAdHost();return true;
}
}catch(e){console.warn("Ad unavailable",e.message)}
}
function tvFilterForum(){
const q=$("tv-forum-search").value.trim().toLowerCase();
for(const row of document.querySelectorAll("#forums-post-list .forum-post"))row.style.display=row.textContent.toLowerCase().includes(q)&&(!$("tv-bookmarks").checked||tvRead("bookmarks").includes(row.dataset.postId))?"":"none";
}
function tvSettings(){
const cutoff=Number(tvRead("expiry",0));
if(cutoff){try{
const k="thovid_continue_"+(currentUser?.uid||"guest"),rows=JSON.parse(localStorage.getItem(k)||"{}");
for(const id in rows)if(rows[id].updatedAt<Date.now()-cutoff*86400000)delete rows[id];
localStorage.setItem(k,JSON.stringify(rows));getRecommendationHistory();
}catch{}}
for(const [id,k] of [["tv-saver","saver"],["tv-pause","paused"],["tv-mentions","mentions"]]){
const field=$(id);field.checked=tvRead(k,k==="mentions");
field.onchange=()=>{tvSave(k,field.checked);if(k==="mentions"&&currentUser)startNotifications(currentUser.uid)};
}
$("tv-expiry").value=tvRead("expiry","0");
$("tv-expiry").onchange=e=>{tvSave("expiry",e.target.value);tvSettings();getRecommendationHistory();window.tvHistory?.()};
}
function tvInit(){
tvSettings();
$("tv-forum-search").oninput=tvFilterForum;$("tv-bookmarks").onchange=tvFilterForum;
const cost=()=>{
const player=$("tv-placement").checked;
$("tv-delay").disabled=!player;
$("tv-price").textContent="Total CAD $"+(THOVID_AD_PRICES[$("thovid-ad-hours").value]+(player&&$("tv-delay").checked ? 0.2 : 0)).toFixed(2);
};
for(const id of ["tv-placement","tv-delay","thovid-ad-hours"])$(id).addEventListener("change",cost);
cost();
document.addEventListener("click",e=>{if(e.target.closest(".thovid-sidebar-link,.thovid-category-link,#search-btn,.video"))tvBusy()},true);
const observer=new MutationObserver(tvReady);
for(const id of ["recommendations","search-results","video-content","feed-panels","category-view-controls"])observer.observe($(id),{subtree:true,childList:true,attributes:true,attributeFilter:["style"]});
$("clip-frame").onclick=()=>{
const p=$("clip-player");if(!p.videoWidth)return showMessage("Load a video first.");
const canvas=tvNode("canvas");canvas.width=p.videoWidth;canvas.height=p.videoHeight;canvas.getContext("2d").drawImage(p,0,0);
const link=tvNode("a");link.download="thumbnail.jpg";link.href=canvas.toDataURL("image/jpeg",.9);link.click();
};
for(const n of [-1,1])$("clip-frame").before(tvButton(n<0?"−0.1 s":"+0.1 s",()=>{const p=$("clip-player");p.pause();if(p.duration)p.currentTime=Math.max(0,Math.min(p.duration,p.currentTime+n/10))}));
}

let currentChannelId=null;
let isPremium=false;
let premiumStatusKnown=false;
let premiumInfo=null;
let premiumExpiryNoticeShownFor=null;
let premiumRingColor="#f5b301";
let isAdmin=false;
let isModerator=false;

let videosUnsubscribe=null;
let currentVideoUnsubscribe=null;
let currentWatchTrackerCleanup=null;
let currentCommentsUnsubscribe=null;
let currentCommentSort="newest";
let currentChannelUnsubscribe=null;
let currentChannelLikeUnsubscribe=null;
let communityPostsUnsubscribe=null;
const communityDiscussionUnsubs=new Map();
let notificationsUnsubscribe = null;
let announcementsUnsubscribe = null;
let siteAnnouncementsUnsubscribe = null;
let thovidAnnouncementCount = 0;
let thovidPersonalUnreadCount = 0;
let moderationNoticesUnsubscribe = null;
let videoNoticeOpen = false;
const acknowledgedRemovalNotices=new Set();


function stopNotifications() {
if (moderationNoticesUnsubscribe) { moderationNoticesUnsubscribe(); moderationNoticesUnsubscribe = null; }
if (announcementsUnsubscribe) { announcementsUnsubscribe(); announcementsUnsubscribe = null; }
thovidAnnouncementCount=0;thovidPersonalUnreadCount=0;
videoNoticeOpen = false;
if (notificationsUnsubscribe) {
notificationsUnsubscribe();
notificationsUnsubscribe = null;
}

const button = document.getElementById("notifications-btn");
const count = document.getElementById("notifications-unread-count");
const list = document.getElementById("notifications-list");

if (button) {
button.hidden = true;
button.removeAttribute("aria-label");
}

if (count) {
count.textContent = "0";
}

if (list) {
list.innerHTML = '<p class="empty">No notifications yet.</p>';
}
const announcementList=document.getElementById("notifications-announcements");
if(announcementList)announcementList.replaceChildren();
}


let lastUploadTime=0;
let videoPageToken=0;
// Preserve the current search page while a video is open. The search results
// remain in the DOM, so returning from a video must not rebuild the home page.
let videoReturnToSearch=false;

let dashboardChannelId=null;
let dashboardLikesInterval=null;

$("channel-profile-pic").src=NO_PROFILE;

function normalizeEmail(v){
return String(v||"").trim().toLowerCase()
}

function escapeHtml(v){
return String(v??"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#039;")
}


// Ensure every signed-in user has a notifications folder.
async function ensureNotificationsFolder(uid) {
if (!uid) {
return false;
}

const notificationsRef = ref(
db,
"users/" + uid + "/notifications"
);

try {
// Check whether the notifications path already exists.
const snapshot = await get(notificationsRef);

// Do not overwrite or delete existing notifications.
if (snapshot.exists()) {
return true;
}

// Initialize the folder with an empty object.
await set(notificationsRef, {});

console.log(
"ThoVid: Notifications folder initialized for",
uid
);

return true;
} catch (error) {
console.error(
"ThoVid: Could not initialize notifications for",
uid,
error
);

return false;
}
}

function thovidSafeChannelLabel(value, fallback = "ThoVid channel") {
const label = String(value || "").trim();
return label && !label.includes("@") ? label : fallback;
}
function thovidReplaceEmails(value, replacement = "ThoVid channel") {
return String(value || "").replace(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\\.[A-Z]{2,}/gi, replacement);
}

async function createNotification(recipientUid, notification) {
const recipient = String(recipientUid || "").trim();
if (!recipient || !notification || typeof notification !== "object") {
console.warn("ThoVid notification was not sent: recipient or notification data is missing.");
return false;
}
if (recipient === currentUser?.uid && notification.type !== "takedown") return false;
try {
let senderName = String(currentUser?.displayName || "ThoVid user").trim();
if (currentChannelId) {
try {
const senderChannelSnap = await get(ref(db, "channels/" + currentChannelId));
const senderChannel = senderChannelSnap.val() || {};
senderName = String(senderChannel.name || senderChannel.username || senderName).trim();
} catch (profileError) {
console.warn("Could not resolve notification sender name:", profileError);
}
}
if (!senderName || senderName.includes("@")) senderName = "ThoVid user";
const itemRef = push(ref(db, "users/" + recipient + "/notifications"));
const record = {
title: thovidReplaceEmails(String(notification.title || "ThoVid notification").slice(0, 120), senderName),
message: thovidReplaceEmails(String(notification.message || "").slice(0, 500), senderName),
type: String(notification.type || "general"),
videoId: notification.videoId || "",
channelId: notification.channelId || "",
forumGroup: notification.forumGroup || "",
postId: notification.postId || "",
collaboratorChannelId: notification.collaboratorChannelId || "",
partyWatchId: notification.partyWatchId || "",
senderUid: currentUser?.uid || "",
senderChannelId: currentChannelId || "",
senderName,
createdAt: Date.now(),
read: false
};
await set(itemRef, record);
const verification = await get(itemRef);
if (!verification.exists()) {
console.error("ThoVid notification write was not confirmed:", {recipientUid:recipient, notificationType:record.type});
return false;
}
console.info("ThoVid notification delivered:", {recipientUid:recipient, notificationId:itemRef.key, notificationType:record.type});
return true;
} catch (error) {
console.error("ThoVid notification could not be delivered:", {recipientUid:recipient, notificationType:notification.type||"general", error});
return false;
}
}

function thovidAnnouncementDismissed(id){
const key="thovid-banner-dismissed-"+id;
try{return localStorage.getItem(key)==="1"}catch(e){
try{return sessionStorage.getItem(key)==="1"}catch{return false}
}
}
function thovidDismissAnnouncement(id,host){
const key="thovid-banner-dismissed-"+id;
try{localStorage.setItem(key,"1")}catch(e){
try{sessionStorage.setItem(key,"1")}catch{}
}
if(host){host.hidden=true;host.replaceChildren();host.setAttribute("aria-hidden","true")}
}
function renderSiteAnnouncement(entries){
const host=document.getElementById("site-announcement-banner");if(!host)return;
const latest=entries&&entries.length?entries[0]:null;
if(!latest){host.hidden=true;host.replaceChildren();host.setAttribute("aria-hidden","true");return}
const [id,a]=latest;
if(thovidAnnouncementDismissed(id)){host.hidden=true;host.replaceChildren();host.setAttribute("aria-hidden","true");return}
host.replaceChildren();
const title=document.createElement("strong");title.textContent=String(a.title||"ThoVid Announcement");
const message=document.createElement("div");message.textContent=String(a.message||"");
const close=document.createElement("button");close.type="button";close.className="site-announcement-close";close.textContent="×";close.setAttribute("aria-label","Dismiss announcement");
close.addEventListener("click",event=>{event.preventDefault();event.stopPropagation();thovidDismissAnnouncement(id,host)});
host.append(title,message,close);host.hidden=false;host.removeAttribute("aria-hidden");
}
function startSiteAnnouncements(){
if(siteAnnouncementsUnsubscribe)return;
siteAnnouncementsUnsubscribe=onValue(ref(db,"siteContent/announcements"),snap=>{
const entries=Object.entries(snap.val()||{}).filter(([,a])=>a&&typeof a==="object").sort((a,b)=>Number(b[1].createdAt||0)-Number(a[1].createdAt||0));
renderSiteAnnouncement(entries);
},error=>console.warn("Site announcement banner could not load:",error));
}
startSiteAnnouncements();

function startNotifications(uid) {
stopNotifications();

const button = $("notifications-btn");
const list = $("notifications-list");
const count = $("notifications-unread-count");

if (!uid || !button || !list || !count) return;

button.hidden = false;

let collaborationRecoveryChecked = false;
notificationsUnsubscribe = onValue(
ref(db, "users/" + uid + "/notifications"),
async snap => {
const raw = snap.val() || {};

// Recover pending collaboration invitations if the original sender
// published the video but the notification write was missed.
if (!collaborationRecoveryChecked) {
collaborationRecoveryChecked = true;
setTimeout(async()=>{
if(currentUser?.uid!==uid||Date.now()-tvRead("inviteScan",0)<300000)return;
try {
const videos = (tvFullCatalog&&Date.now()-tvFullCatalog.at<60000)
?tvFullCatalog.rows:(await get(ref(db,"videos"))).val()||{};
if(currentUser?.uid!==uid)return;
for (const [videoId, video] of Object.entries(videos)) {
if (!video || !video.collaborationInvites) continue;
for (const [channelId, invite] of Object.entries(video.collaborationInvites)) {
if (!invite || invite.status !== "pending" || invite.invitedUid !== uid) continue;
const alreadyNotified = Object.values(raw).some(n =>
n && n.type === "collaboration_invite" &&
n.videoId === videoId && n.collaboratorChannelId === channelId
);
if (alreadyNotified) continue;
const channelSnap = await get(ref(db, "channels/" + channelId));
if (!channelSnap.exists() || channelSnap.val()?.ownerId !== uid) continue;
const recoveredRef = push(ref(db, "users/" + uid + "/notifications"));
await set(recoveredRef, {
title: "Video collaboration invitation",
message: String(video.channelName || "A creator") +
" invited your channel to collaborate on “" +
String(video.title || "a video") +
"”. Accept to show the video on both channels.",
type: "collaboration_invite",
videoId,
channelId: video.channelId || "",
collaboratorChannelId: channelId,
senderUid: video.ownerId || "",
senderName: String(video.channelName || "ThoVid creator"),
createdAt: Number(invite.invitedAt || video.publishedAt || Date.now()),
read: false
});
console.info("Recovered missing ThoVid collaboration notification:", {uid, videoId, channelId});
}
}
if(currentUser?.uid===uid)tvSave("inviteScan",Date.now());
} catch (recoveryError) {
console.warn("Could not recover pending collaboration notifications:", recoveryError);
}
},3500);
}

let notificationPrefs={};
try {
const prefsSnap=await get(ref(db,"users/"+uid+"/notificationPreferences"));
notificationPrefs=prefsSnap.val()||{};
} catch(error) {
console.warn("Notification preferences could not be loaded:",error);
}

const items = Object.entries(raw)
.filter(([id, n]) => {
if(!n || typeof n !== "object")return false;
const type=String(n.type||"");
if(tvBlocked(n.senderUid)&&["mention","comment","party_watch_invite","new_video"].includes(type))return false;
if(type==="mention")return tvRead("mentions",true);
if(type==="party_watch_invite")return notificationPrefs.partyWatch!==false;
if(type.startsWith("forum_")||type.includes("forum"))return notificationPrefs.forums!==false;
if(type==="collaboration_invite")return notificationPrefs.collaborations!==false;
return notificationPrefs.other!==false;
})
.sort((a, b) =>
Number(b[1].createdAt || 0) -
Number(a[1].createdAt || 0)
);

const unread = items.filter(([id, n]) => !n.read).length;
thovidPersonalUnreadCount=unread;
count.textContent = String(unread+thovidAnnouncementCount);
button.setAttribute(
"aria-label",
unread + " unread notifications"
);

list.innerHTML = "";

if (!items.length) {
list.innerHTML = '<p class="empty">No notifications yet.</p>';
return;
}

items.slice(0, 50).forEach(([id, n]) => {
const row = document.createElement("div");
row.dataset.thovidNotificationId=id;
row.dataset.thovidNotificationType=String(n.type||"");
row.style.cssText =
"display:flex;align-items:flex-start;gap:10px;" +
"padding:9px;border-top:1px solid #eee;" +
"background:" + (n.read ? "#fff" : "#f1f6ff");

const content = document.createElement("div");
content.style.cssText =
"flex:1;min-width:0;cursor:pointer";

const title = document.createElement("strong");
const safeSender = thovidSafeChannelLabel(n.senderName, "ThoVid channel");
title.textContent = thovidReplaceEmails(n.title || "ThoVid notification", safeSender);

const message = document.createElement("div");
message.textContent = thovidReplaceEmails(n.message || "", safeSender);
message.style.marginTop = "3px";

const date = document.createElement("small");
date.style.color = "#666";
date.textContent = n.createdAt
? new Date(Number(n.createdAt)).toLocaleString()
: "";

const sender = document.createElement("small");
sender.style.cssText = "display:block;color:#555;margin-top:3px;font-weight:600";
sender.textContent = n.senderName && !String(n.senderName).includes("@") ? String(n.senderName) : "ThoVid";
content.append(title, message, sender, date);
if(n.type==="mention")content.append(tvButton("Open mention",()=>content.click()));
if(n.type==="party_watch_invite"&&!n.partyWatchResponse){
const partyActions=document.createElement("div");
partyActions.style.cssText="display:flex;gap:6px;flex-wrap:wrap;margin-top:7px";
const acceptParty=document.createElement("button");
acceptParty.type="button";acceptParty.textContent="Accept invitation";
const declineParty=document.createElement("button");
declineParty.type="button";declineParty.textContent="Decline";
acceptParty.onclick=async event=>{
event.stopPropagation();acceptParty.disabled=true;declineParty.disabled=true;
try{
await update(ref(db,"users/"+uid+"/notifications/"+id),{read:true,partyWatchResponse:"accepted"});
if(typeof window.thovidAcceptPartyInvite==="function")await window.thovidAcceptPartyInvite(n.partyWatchId);else showMessage("Party Watch is still loading. Please try again.");
}catch(error){acceptParty.disabled=false;declineParty.disabled=false;showMessage(error.message||"Could not join Party Watch.");}
};
declineParty.onclick=async event=>{
event.stopPropagation();acceptParty.disabled=true;declineParty.disabled=true;
try{await update(ref(db,"users/"+uid+"/notifications/"+id),{read:true,partyWatchResponse:"declined"});}
catch(error){acceptParty.disabled=false;declineParty.disabled=false;console.warn("Could not decline Party Watch invitation:",error);}
};
partyActions.append(acceptParty,declineParty);content.appendChild(partyActions);
}

if(n.type==="collaboration_invite"&&!n.collaborationResponse){
const collaborationActions=document.createElement("div");
collaborationActions.style.cssText="display:flex;gap:6px;flex-wrap:wrap;margin-top:7px";
const acceptCollaboration=document.createElement("button");
acceptCollaboration.type="button";
acceptCollaboration.textContent="Accept";
const declineCollaboration=document.createElement("button");
declineCollaboration.type="button";
declineCollaboration.textContent="Decline";
acceptCollaboration.onclick=event=>{
event.stopPropagation();
acceptCollaboration.disabled=true;
declineCollaboration.disabled=true;
void window.thovidRespondToCollaboration(uid,id,n,true);
};
declineCollaboration.onclick=event=>{
event.stopPropagation();
acceptCollaboration.disabled=true;
declineCollaboration.disabled=true;
void window.thovidRespondToCollaboration(uid,id,n,false);
};
collaborationActions.append(acceptCollaboration,declineCollaboration);
content.appendChild(collaborationActions);
}

content.onclick = async () => {
if(n.videoId||n.channelId||n.type==="forum_reply")$("notifications-panel").style.display="none";
try {
if (!n.read) {
const markRead=update(ref(db,"users/"+uid+"/notifications/"+id),{read:true});
await Promise.race([markRead,thovidSleep(500)]);

}
} catch (e) {
console.warn("Could not mark notification read:", e);
}

if(n.type==="forum_reply"&&n.forumGroup&&n.postId){thovidForumOpen(n.forumGroup,n.postId);}
else if (n.videoId) {
const key=String(n.videoId).trim();
if(!/^[-\w]+$/.test(key))return showMessage("This video link is unavailable.");
try{await openVideo({},key)}catch{showMessage("Could not open this video. Please try again.")}
} else if (n.channelId) {
stopVideoPlayback();
openChannel(n.channelId);
}
};

const deleteButton = document.createElement("button");
deleteButton.type = "button";
deleteButton.textContent = "Delete";
deleteButton.title = "Delete this notification";
deleteButton.style.cssText = "flex-shrink:0";

deleteButton.onclick = async event => {
event.stopPropagation();

if (!currentUser || currentUser.uid !== uid) return;

deleteButton.disabled = true;

try {
await remove(
ref(db, "users/" + uid + "/notifications/" + id)
);
} catch (e) {
deleteButton.disabled = false;
showMessage(
"Could not delete notification: " + e.message
);
}
};

row.append(content, deleteButton);
list.appendChild(row);
});
},
error => {
console.error("Notifications could not load:", error);
showMessage("Could not load notifications.");
}
);
thovidAnnouncementCount=0;

}

// Open or close the notification panel.
$("notifications-btn").onclick = () => {
const panel = $("notifications-panel");

if (panel) {
panel.style.display =
panel.style.display === "block" ? "none" : "block";
}
};


// Keep the notification controls inside the watch overlay on standalone links.
if(document.body.dataset.page==="watch"){
const panel=$("notifications-panel");
panel.style.maxHeight="55dvh";
panel.style.overflowY="auto";
$("back-to-app").after($("notifications-btn"),panel);
}
// Close the notification panel.
$("notifications-close").onclick = () => {
$("notifications-panel").style.display = "none";
};


// Mark all notifications as read.
$("notifications-mark-all-read").onclick = async () => {
if (!currentUser) return;

try {
const snap = await get(
ref(
db,
"users/" + currentUser.uid + "/notifications"
)
);

const data = snap.val() || {};
const changes = {};

Object.keys(data).forEach(id => {
if (data[id] && !data[id].read) {
changes[id + "/read"] = true;
}
});

if (Object.keys(changes).length) {
await update(
ref(
db,
"users/" + currentUser.uid + "/notifications"
),
changes
);
}
} catch (e) {
showMessage(
"Could not mark notifications as read: " + e.message
);
}
};

function showMessage(message){
$("site-message").textContent=message;
$("site-message").style.display="block";
clearTimeout(showMessage.timer);
showMessage.timer=setTimeout(()=>$("site-message").style.display="none",4500)
}


function showFullChannelDescription(description) {
const box = $("site-box-container");
box.innerHTML = "";

const panel = document.createElement("div");
panel.className = "site-box";
panel.setAttribute("role", "dialog");
panel.setAttribute("aria-modal", "true");
panel.setAttribute("aria-label", "Full channel description");
panel.style.maxHeight = "80vh";
panel.style.display = "flex";
panel.style.flexDirection = "column";

const title = document.createElement("div");
title.className = "site-box-title";
title.textContent = "Channel Description";

const content = document.createElement("div");
content.className = "site-box-message";
content.style.overflowY = "auto";
content.style.overflowWrap = "anywhere";
content.style.whiteSpace = "pre-wrap";
content.style.maxHeight = "55vh";
content.textContent = description;

const buttons = document.createElement("div");
buttons.className = "site-box-buttons";

const close = document.createElement("button");
close.type = "button";
close.textContent = "Close";
close.className = "site-box-primary";
close.onclick = closeSiteBox;

buttons.appendChild(close);
panel.append(title, content, buttons);
box.appendChild(panel);
box.style.display = "flex";

close.focus();
}

function closeSiteBox(){
const box=$("site-box-container");
box.style.display="none";
box.style.background="rgba(0,0,0,.32)";
box.innerHTML="";
}

function showSiteBox(title,message,buttons=[]){
const box=$("site-box-container");
box.innerHTML="";

const b=document.createElement("div");
b.className="site-box";

const t=document.createElement("div");
t.className="site-box-title";
t.textContent=title;

const m=document.createElement("div");
m.className="site-box-message";
m.textContent=message;

const bs=document.createElement("div");
bs.className="site-box-buttons";

for(const x of buttons){
const btn=document.createElement("button");
btn.textContent=x.text;
if(x.className)btn.className=x.className;

btn.onclick=async()=>{
try{
await x.action?.()
}catch(e){
console.error(e);
showMessage(e.message||"Something went wrong.")
}
};

bs.appendChild(btn)
}

b.append(t,m,bs);
box.appendChild(b);
box.style.display="flex"
}

function askSiteConfirmation(title,message,confirmText="Continue",danger=false){
return new Promise(resolve=>{
showSiteBox(title,message,[
{text:"Cancel",action:()=>{closeSiteBox();resolve(false)}},
{text:confirmText,className:danger?"site-box-danger":"site-box-primary",action:()=>{closeSiteBox();resolve(true)}}
]);
});
}


function stopVideoPlayback(){
const p = document.getElementById("video-player");

if (!p) return;
p.tvDispose?.();

try {
p.pause();
} catch (e) {
console.warn("ThoVid: Could not pause video.", e);
}

try {
p.removeAttribute("src");
p.load();
} catch (e) {
console.warn("ThoVid: Could not clear video source.", e);
}
}


function cleanupVideo(){
document.body.classList.remove("watching-short");
tvWatchRelease?.();tvWatchRelease=null;tvPinned="";
$("video-content")?.classList.remove("tv-short");
const adVideo=document.getElementById("video-player");
if(adVideo?.__thovidAdCleanup){try{adVideo.__thovidAdCleanup();}catch(error){console.warn("ThoVid ad cleanup:",error);}}
stopVideoPlayback();
if(currentWatchTrackerCleanup){
try{currentWatchTrackerCleanup()}catch(e){console.warn("Watch tracker cleanup:",e)}
currentWatchTrackerCleanup=null;
}

if(currentVideoUnsubscribe){
currentVideoUnsubscribe();
currentVideoUnsubscribe=null
}

if(currentCommentsUnsubscribe){
currentCommentsUnsubscribe();
currentCommentsUnsubscribe=null
}
}

function cleanupChannel(){
document.getElementById("tv-channel-tools")?.remove();
document.getElementById("channel-block-btn")?.remove();
if(communityPostsUnsubscribe){
communityPostsUnsubscribe();
communityPostsUnsubscribe=null;
}
for(const unsubscribe of communityDiscussionUnsubs.values()){try{unsubscribe();}catch{}}
communityDiscussionUnsubs.clear();
if(currentChannelUnsubscribe){
currentChannelUnsubscribe();
currentChannelUnsubscribe=null
}

if(currentChannelLikeUnsubscribe){
currentChannelLikeUnsubscribe();
currentChannelLikeUnsubscribe=null
}
}

let homeRevision=0;
function cleanupVideos(){
homeRevision++;
tvHomeGeneration++;
if(videosUnsubscribe){
videosUnsubscribe();
videosUnsubscribe=null
}
}

function cleanupDashboard(){
if(dashboardLikesInterval){
clearInterval(dashboardLikesInterval);
dashboardLikesInterval=null
}

dashboardChannelId=null;

const menu=$("profile-menu");
if(menu)menu.style.display="none"
}

function initThoVidDisplayAds(){}
function showApp(){
const forumView=$("forums-view");if(forumView)forumView.style.display="none";
if(typeof thovidForumUnsub!=="undefined"&&thovidForumUnsub){try{thovidForumUnsub();}catch(e){}thovidForumUnsub=null;}
$("masthead-bar-contents").style.display="flex";
$("main-navigation").style.display="flex";
cleanupDashboard();
$("discovery-buttons").style.display=currentUser?"inline-flex":"none";
cleanupVideo();

$("auth").style.display="none";
$("account-entry-wrap").style.display=currentUser?"none":"inline-block";
if(currentUser)$("auth").style.display="none";
$("search-area").style.display="block";
$("app").style.display="block";
requestAnimationFrame(initThoVidDisplayAds);
$("user-area").style.display="flex";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("ban-view").style.display="none";
$("dashboard-view").style.display="none";
$("settings-view").style.display="none";
$("premium-view").style.display="none";
$("playlist-view").style.display="none";
$("games-view").style.display="none";
$("game-player-view").style.display="none";

const signedIn=!!currentUser;
$("my-channel-btn").style.display=signedIn?"inline-block":"none";
$("profile-menu-wrap").style.display=signedIn?"inline-block":"none";
$("settings-shortcut").style.display=signedIn?"inline-block":"none";
$("logout").style.display=signedIn?"inline-block":"none";
$("moderation-btn").style.display=isModerator?"inline-block":"none";
$("admin-open-btn").style.display=isAdmin?"inline-block":"none";
}
function showAuth(){
/* Authentication is optional: guests can browse public videos and channels. */
$("masthead-bar-contents").style.display="flex";
$("main-navigation").style.display="flex";
$("discovery-buttons").style.display="none";
$("auth").style.display="none";
$("account-entry-wrap").style.display="inline-block";
$("account-entry-menu").style.display="none";
$("account-entry-btn").setAttribute("aria-expanded","false");
$("search-area").style.display="block";
$("app").style.display="block";
$("user-area").style.display="flex";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("ban-view").style.display="none";
$("dashboard-view").style.display="none";
$("settings-view").style.display="none";
$("premium-view").style.display="none";
$("playlist-view").style.display="none";
$("games-view").style.display="none";
$("game-player-view").style.display="none";
$("my-channel-btn").style.display="none";
$("profile-menu-wrap").style.display="none";
$("settings-shortcut").style.display="none";
$("logout").style.display="none";
$("moderation-btn").style.display="none";
$("admin-open-btn").style.display="none";
$("channel-info").textContent="";
$("creator-actions").style.display="none";
}

function banIsActive(ban){
if(!ban)return false;
const expires=Number(ban.expiresAt||0);
return expires===0||expires>Date.now()
}

function isAdminUser(){
return !!currentUser&&(normalizeEmail(currentUser.email)===ADMIN_EMAIL||isAdmin===true)
}

async function checkAdminAccess(uid){
if(!uid)return false;
try{const snap=await get(ref(db,"admins/"+uid));return snap.exists()&&snap.val()===true}catch(error){console.warn("Admin access check failed:",error);return false}
}

async function checkModerator(uid){
if(!uid)return false;

try{
const s=await get(ref(db,"moderators/"+uid));
return s.exists()&&s.val()===true
}catch(e){
console.error("Moderator check:",e);
return false
}
}

async function refreshModerationState(){
if(!currentUser){
isAdmin=false;
isModerator=false;
$("moderation-btn").style.display="none";
$("admin-open-btn").style.display="none";
$("balloons-btn").style.display="none";
$("admin-panel").style.display="none";
return
}

isAdmin=normalizeEmail(currentUser.email)===ADMIN_EMAIL||await checkAdminAccess(currentUser.uid);
isModerator=isAdmin||await checkModerator(currentUser.uid);
$("admin-open-btn").style.display=isAdmin?"inline-block":"none";
$("balloons-btn").style.display=isAdmin?"inline-block":"none";

$("moderation-btn").style.display=isModerator?"inline-block":"none";
$("admin-moderator-area").style.display=isAdmin?"block":"none";
if(isAdmin)void loadAdminAccessList()
}

async function findUserByEmail(email){
const wanted=normalizeEmail(email);
if(!wanted)return null;

const snap=await get(ref(db,"users"));
const users=snap.val()||{};

for(const uid of Object.keys(users)){
const u=users[uid];

if(u&&normalizeEmail(u.email)===wanted){
return{uid,...u}
}
}

return null
}

function closeProfileMenu(){
const menu=$("profile-menu");
if(menu){menu.style.display="none";$("profile-button")?.setAttribute("aria-expanded","false")}
}
function toggleProfileMenu(){
const menu=$("profile-menu");
if(!menu)return;
const next=menu.style.display!=="block";
menu.style.display=next?"block":"none";
$("profile-button").setAttribute("aria-expanded",String(next));
}
document.addEventListener("click",event=>{
if(!event.target.closest("#profile-menu-wrap"))closeProfileMenu();
});
document.addEventListener("keydown",event=>{if(event.key==="Escape")closeProfileMenu()});

async function loadProfileButton(){
const wrap=$("profile-menu-wrap");

if(!currentUser||!currentChannelId){
wrap.style.display="none";
$("profile-menu").style.display="none";
return
}

try{
const snap=await get(ref(db,"channels/"+currentChannelId));

if(!snap.exists()){
wrap.style.display="none";
return
}

const channel=snap.val()||{};

if(channel.terminated||(channel.banned&&banIsActive(channel.ban))){
wrap.style.display="none";
return
}

wrap.style.display="inline-block";

const button=$("profile-button");
const pic=channelArtworkImageUrl(channel,"profile");

if(pic){
button.classList.remove("no-pic");
button.innerHTML="";

const img=document.createElement("img");
img.src=pic;
img.alt="";

img.onerror=()=>{
button.classList.add("no-pic");
button.innerHTML="";
button.textContent=(channel.name||currentUser.email||"T").charAt(0).toUpperCase()
};

button.appendChild(img)
}else{
button.classList.add("no-pic");
button.innerHTML="";
button.textContent=(channel.name||currentUser.email||"T").charAt(0).toUpperCase()
}
applyPremiumRing(button);
}catch(e){
console.error("Profile button:",e);
wrap.style.display="none"
}
}

async function signOutUser(){
$("main-navigation").style.display="none";
videoPageToken++;

stopNotifications();

cleanupDashboard();
cleanupVideo();
cleanupChannel();
cleanupVideos();

try{
await signOut(auth)
}catch(e){
showMessage(e.message)
}
}

async function openDashboard(){
if(!currentUser)return showMessage("You must be logged in.");
if(!currentChannelId)return showMessage("You must have a channel to open the dashboard.");

$("profile-menu").style.display="none";

try{
const snap=await get(ref(db,"channels/"+currentChannelId));

if(!snap.exists()){
currentChannelId=null;
await loadProfileButton();
return showMessage("Your channel could not be found.")
}

const channel=snap.val()||{};
const accountSnap=await get(ref(db,"users/"+currentUser.uid));
const account=accountSnap.val()||{};
premiumRingColor=/^#[0-9a-f]{6}$/i.test(account.premiumRingColor||"")?account.premiumRingColor:"#f5b301";
$("premium-ring-color").value=premiumRingColor;
$("save-premium-ring").disabled=!isPremium;
$("premium-ring-status").textContent=isPremium?"Premium feature":"Premium membership required";
applySavedTheme(account.theme||"light");
$("settings-birth-date").value=account.birthDate||"";
const accountAge=getAgeFromBirthDate(account.birthDate);
$("settings-safesearch").checked=accountAge!==null&&accountAge<18?true:account.safeSearch===true;
$("settings-safesearch").disabled=accountAge!==null&&accountAge<18;

if(channel.terminated){
showBanPage("terminated",channel.terminationReason||"Content moderation",channel.terminatedAt);
return
}

if(channel.banned&&banIsActive(channel.ban)){
showBanPage("channel",channel.ban.reason||"Content moderation");
return
}

cleanupVideos();
cleanupVideo();
cleanupChannel();

dashboardChannelId=currentChannelId;

$("auth").style.display="none";
$("search-area").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("ban-view").style.display="none";
$("settings-view").style.display="none";
$("playlist-view").style.display="none";
$("dashboard-view").style.display="block";
tvTop("dashboard-view");

openStudioPage("overview");
try{await loadStudio();}catch(error){console.error("Studio data loading:",error);showMessage("Studio opened, but some channel data could not load: "+error.message);}

if(dashboardLikesInterval){
clearInterval(dashboardLikesInterval)
}

dashboardLikesInterval=setInterval(()=>{
if(dashboardChannelId)loadDashboardLikes()
},3000)

}catch(e){
console.error("Dashboard:",e);
showMessage("Could not open dashboard: "+e.message)
}
}

async function closeDashboard(){
cleanupDashboard();

$("dashboard-view").style.display="none";

if(!currentUser){
showAuth();
return
}

$("search-area").style.display="block";
$("user-area").style.display="flex";
$("app").style.display="block";

try{
await checkChannel();
await loadProfileButton();
restoreCurrentMainTab();
}catch(e){
console.error("Close dashboard:",e);
showMessage("Could not return to ThoVid: "+e.message)
}
}

async function loadDashboard(){

if(!dashboardChannelId)return;

try{

const channelSnap=await get(
ref(db,"channels/"+dashboardChannelId)
);

if(!channelSnap.exists()){

showMessage("Your channel no longer exists.");

await loadProfileButton();

return;
}

const channel=channelSnap.val()||{};

if(channel.terminated){

showBanPage(
"terminated",
channel.terminationReason||"Content moderation"
);

return;
}

if(
channel.banned&&
banIsActive(channel.ban)
){

showBanPage(
"channel",
channel.ban.reason||"Content moderation"
);

return;
}

const channelName=$("dashboard-channel-name");
const channelEmail=$("dashboard-channel-email");
const profilePic=$("dashboard-profile-pic");
const likes=$("dashboard-likes");

if(channelName){
channelName.textContent=
channel.name||"My Channel";
}

if(channelEmail){
channelEmail.textContent=
currentUser?.email||"";
}

if(profilePic){

profilePic.src=
channelArtworkImageUrl(channel,"profile");

profilePic.onerror=()=>{
profilePic.src=NO_PROFILE;
};
}

if(likes){

likes.textContent=
Number(channel.likes||0)
.toLocaleString();
}

await loadDashboardVideos();

}catch(e){

console.error("Dashboard:",e);

showMessage(
"Could not load dashboard: "+e.message
);
}
}

async function loadDashboardLikes(){
if(!dashboardChannelId||!currentUser)return;

try{
const snap=await get(ref(db,"channels/"+dashboardChannelId));

if(!snap.exists())return;

const channel=snap.val()||{};

if(channel.terminated){
showBanPage("terminated",channel.terminationReason||"Content moderation",channel.terminatedAt);
return
}

if(channel.banned&&banIsActive(channel.ban)){
showBanPage("channel",channel.ban.reason||"Content moderation");
return
}

$("dashboard-likes").textContent=Number(channel.likes||0).toLocaleString()
}catch(e){
console.error("Dashboard likes:",e)
}
}

async function loadDashboardVideos(){
if(!dashboardChannelId)return;

try{
const videosQuery=query(
ref(db,"videos"),
orderByChild("channelId"),
equalTo(dashboardChannelId)
);

const snap=await get(videosQuery);
const all=snap.val()||{};
const videos=[];

for(const[id,video]of Object.entries(all)){
if(!video)continue;
if(video.channelId!==dashboardChannelId)continue;
if(video.terminated)continue;
if(video.banned&&banIsActive(video.ban))continue;

videos.push({id,...video})
}

videos.sort((a,b)=>
(Date.parse(b.uploaded||"")||0)-
(Date.parse(a.uploaded||"")||0)
);

const box=$("studio-video-list");
box.innerHTML="";

if(!videos.length){
box.innerHTML='<div style="border:1px solid #ddd;background:#fff;padding:15px">You have no videos yet.</div>';
drawDashboardGraph([]);
return
}

for(const video of videos){
const item=document.createElement("div");
item.className="dashboard-video";
item.style.cursor="pointer";

const img=document.createElement("img");

img.className="thumbnail";
img.alt=video.title||"Video thumbnail";

loadThumbnailWithServerFallback(img,video);
const info=document.createElement("div");
info.className="dashboard-video-info";

const title=document.createElement("div");
title.className="dashboard-video-title";
title.textContent=video.title||"Untitled video";

const stats=document.createElement("div");
stats.className="dashboard-video-stats";
stats.textContent=
Number(video.views||0).toLocaleString()+
" views · "+
Number(video.likes||0).toLocaleString()+
" likes · "+
Number(video.dislikes||0).toLocaleString()+
" dislikes";

info.append(title,stats);
item.append(img,info);

item.onclick=async()=>{
cleanupDashboard();
$("dashboard-view").style.display="none";
$("user-area").style.display="flex";
await openVideo(video,video.id)
};

box.appendChild(item)
}

drawDashboardGraph(videos)

}catch(e){
console.error("Dashboard videos:",e);

$("studio-video-list").innerHTML=
'<div style="border:1px solid #ddd;background:#fff;padding:15px">Could not load your videos.</div>';

drawDashboardGraph([])
}
}

function drawDashboardGraph(videos){
const canvas=$("dashboard-views-canvas");
if(!canvas)return;

const parent=canvas.parentElement;
const rect=parent.getBoundingClientRect();

const dpr=window.devicePixelRatio||1;
const cssWidth=Math.max(300,Math.floor(rect.width));
const cssHeight=Math.max(200,Math.floor(rect.height));

canvas.width=cssWidth*dpr;
canvas.height=cssHeight*dpr;

const ctx=canvas.getContext("2d");
if(!ctx)return;

ctx.clearRect(0,0,canvas.width,canvas.height);

const w=canvas.width;
const h=canvas.height;

const values=videos.map(v=>Number(v.views||0)).reverse();

if(!values.length){
ctx.fillStyle="#777";
ctx.font=(14*dpr)+"px Arial";
ctx.fillText("No views yet",20*dpr,35*dpr);
return
}

const max=Math.max(...values,1);

const left=45*dpr;
const right=15*dpr;
const top=20*dpr;
const bottom=35*dpr;

const graphW=w-left-right;
const graphH=h-top-bottom;

ctx.font=(11*dpr)+"px Arial";

for(let i=0;i<=4;i++){
const y=top+(graphH*i/4);

ctx.strokeStyle="#ddd";
ctx.lineWidth=dpr;

ctx.beginPath();
ctx.moveTo(left,y);
ctx.lineTo(w-right,y);
ctx.stroke();

ctx.fillStyle="#777";

ctx.fillText(
Math.round(max-(max*i/4)).toLocaleString(),
5*dpr,
y+4*dpr
)
}

ctx.strokeStyle="#111";
ctx.lineWidth=2*dpr;
ctx.beginPath();

values.forEach((value,index)=>{
const x=values.length===1
?left+graphW/2
:left+(graphW*index/(values.length-1));

const y=top+graphH-(value/max)*graphH;

if(index===0)ctx.moveTo(x,y);
else ctx.lineTo(x,y)
});

ctx.stroke();

ctx.fillStyle="#111";

values.forEach((value,index)=>{
const x=values.length===1
?left+graphW/2
:left+(graphW*index/(values.length-1));

const y=top+graphH-(value/max)*graphH;

ctx.beginPath();
ctx.arc(x,y,3*dpr,0,Math.PI*2);
ctx.fill()
})
}

const reportReasons=[
"Sexual content","Violent or repulsive content","Hateful or abusive content","Harassment or bullying",
"Harmful or dangerous acts","Suicide, self-harm, or eating disorders","Misinformation","Child abuse",
"Promotes terrorism","Spam or misleading","Legal issue","Impersonation","Other"
];
const reportTypes={video:"Video",channel:"Channel",comment:"Comment",post:"Community post"};
function reportKind(record){
return Object.hasOwn(reportTypes,record.reportType)?record.reportType:"video";
}
function reportCategory(record){
const raw=String(record.reason||"Other");
const legacy={spam:9,harassment:3,dangerous:4,copyright:10,misinformation:6,impersonation:11,other:12};
return reportReasons[legacy[raw]]||raw;
}
function reportVideo(videoId){openReport("video",{videoId})}
function openReport(kind,target){
if(!currentUser)return showMessage("Sign in to report content.");
const uid=currentUser.uid;
showSiteBox("Report "+reportTypes[kind].toLowerCase(),"Choose the category that best describes the problem.",[]);
const box=$("site-box-container").querySelector(".site-box");
box.classList.add("tv-report-dialog");
const form=tvNode("form"),category=tvNode("select"),details=tvNode("textarea"),error=tvNode("p");
category.setAttribute("aria-label","Report category");category.required=true;
category.add(new Option("Select a category",""));
reportReasons.forEach(label=>category.add(new Option(label,label)));
details.placeholder="Optional details or video timestamp";details.maxLength=1000;details.rows=4;
details.setAttribute("aria-label","Report details");error.setAttribute("role","alert");
const submit=tvNode("button","Submit report");submit.type="submit";submit.className="site-box-primary";
const cancel=tvButton("Cancel",closeSiteBox);
form.append(category,details,error,cancel,submit);box.append(form);category.focus();
const record=push(ref(db,"videoReports"));
form.onsubmit=async event=>{
event.preventDefault();
if(submit.disabled||!reportReasons.includes(category.value)||currentUser?.uid!==uid)return;
submit.disabled=cancel.disabled=true;error.textContent="Sending…";
try{
await set(record,{...target,reportType:kind,
reason:category.value,details:details.value.trim(),reportedBy:uid,reportedEmail:currentUser.email||"",createdAt:Date.now(),status:"pending"});
if(box.isConnected)closeSiteBox();
showMessage("Report submitted. Thank you.");
}catch(e){error.textContent="Report could not be saved. "+e.message;submit.disabled=cancel.disabled=false}
};
}
let reportRows=[],reportSelection="video",reportPreviewToken=0,reportScroll=0;
function closeReportPreview(){
reportPreviewToken++;
const panel=$("report-preview"),p=panel.querySelector("video");
if(p){p.tvDispose?.();p.pause();p.removeAttribute("src");p.load()}
panel.replaceChildren();panel.hidden=true;$("moderation-grid").hidden=false;
$("mod-view").scrollTop=reportScroll;
}
function reportPath(r){
const kind=reportKind(r);
const parts=kind==="channel"?["channels",r.channelId]:
kind==="post"?["communityPosts",r.channelId,r.postId]:
kind==="comment"?(r.gameId?["gameComments",r.gameId,r.commentId]:["videoComments",r.videoId,r.commentId,...(r.replyId?["replies",r.replyId]:[])]):
["videos",r.videoId];
if(!parts.every(p=>typeof p==="string"&&/^[-\w]{1,160}$/.test(p)))throw Error("Missing or invalid content ID.");
return parts.join("/");
}
async function viewReport(key,r){
if(!isModerator||!currentUser)return;
const ticket=++reportPreviewToken,kind=reportKind(r),pane=$("report-preview");
reportScroll=$("mod-view").scrollTop;
$("moderation-grid").hidden=true;pane.hidden=false;
const back=tvButton("← Back to reports",closeReportPreview),target=tvNode("article","Loading reported content…");
pane.replaceChildren(back,tvNode("h2",reportTypes[kind]+" report"),tvNode("strong",reportCategory(r)),tvNode("p",r.details||"No additional details."),target);
$("mod-view").scrollTop=0;back.focus();
try{
const path=reportPath(r);
const entry=kind==="comment"&&r.gameId?(await gameApi("/games/"+encodeURIComponent(r.gameId)+"/comments",{method:"GET"})).data.comments?.[r.commentId]:(await get(ref(db,path))).val();
if(ticket!==reportPreviewToken||!isModerator)return;
if(!entry)throw Error("This content has been removed or is unavailable.");
target.replaceChildren(tvNode("h3",entry.title||entry.name||entry.channelName||reportTypes[kind]),tvNode("small",path));
if(kind==="video"){
if(entry.premiumOnly)target.append(tvNode("p","Premium access is required to play this video."));
else{
const p=createPlayer(entry);p.removeAttribute("id");p.className="review-player";target.append(p);
}
}
if(kind==="channel"){
target.append(tvNode("p","@"+(entry.username||"Unknown")),tvNode("p",entry.linksText||""));
const artwork=channelArtworkImageUrl(entry,"profile");
if(artwork){const img=tvNode("img");img.width=90;img.alt="Channel profile";img.src=artwork;target.append(img)}
}
target.append(tvNode("p",entry.text||entry.description||""));
if(kind==="post"&&Array.isArray(entry.choices))entry.choices.forEach(x=>target.append(tvNode("li",x)));
if(kind==="comment"&&/^data:image\/(gif|jpeg);base64,[a-zA-Z0-9+/=]+$/.test(entry.attachment||"")){
target.append(tvButton("View reported attachment",b=>{const img=tvNode("img");img.className="tv-attachment";img.src=entry.attachment;b.replaceWith(img)}));
}
if(kind==="video"||kind==="channel"){
const link=tvNode("a","Open "+kind+" in a new tab");link.href="/"+kind+"="+encodeURIComponent(kind==="video"?r.videoId:r.channelId);link.target="_blank";link.rel="noopener";target.append(link);
}
if(kind==="comment"&&typeof entry.uid==="string"){
if(!r.gameId)target.append(tvButton(r.replyId?"Delete reply":"Delete comment and replies",async()=>{
if(!confirm("Permanently remove this content, including any attached image or GIF?"))return;
await remove(ref(db,path));
closeReportPreview();showMessage("Reported content deleted.");
}));
const c=await getUserChannel(entry.uid).catch(()=>null);
if(ticket===reportPreviewToken)target.append(tvNode("p","Author · "+(c?.name||entry.author||entry.uid)));
}
}catch(e){if(ticket===reportPreviewToken)target.textContent=e.message}
}
function drawReports(){
const list=$("video-reports"),tabs=$("report-tabs");
tabs.replaceChildren();list.replaceChildren();
for(const [kind,label] of Object.entries(reportTypes)){
const count=reportRows.filter(([,r])=>reportKind(r)===kind&&(!r.status||r.status==="pending")).length;
const btn=tvButton(label+" reports · "+count+" pending",()=>{reportSelection=kind;drawReports()});
btn.setAttribute("aria-pressed",String(kind===reportSelection));tabs.append(btn);
}
const reason=$("report-category").value,status=$("report-status").value;
const rows=reportRows.filter(([,r])=>reportKind(r)===reportSelection&&(!reason||reportCategory(r)===reason)&&(!status||(r.status||"pending")===status));
if(!rows.length)list.append(tvNode("p","No matching "+reportTypes[reportSelection].toLowerCase()+" reports."));
for(const [key,r] of rows){
const card=tvNode("article");card.className="report-card";
const stamp=new Date(Number(r.createdAt));
card.append(tvNode("strong",reportCategory(r)),tvNode("div",(r.status||"pending")+" · "+(isNaN(stamp)?"Unknown date":stamp.toLocaleString())),
tvNode("div",reportTypes[reportSelection]+" · "+(r.replyId||r.commentId||r.postId||r.channelId||r.videoId||"Unknown")),tvNode("small","Reported by "+(r.reportedEmail||r.reportedBy||"Unknown")),tvNode("p",r.details||""));
const action=async status=>{
if(!isModerator||!currentUser)return;
const record=ref(db,"videoReports/"+key);
if(status==="delete"){
if(!confirm("Delete this report only?"))return;
await remove(record);
}else await update(record,{status,reviewedBy:currentUser.uid,[status==="dismissed"?"dismissedAt":"reviewedAt"]:Date.now()});
await loadVideoReports();
};
card.append(tvButton("View "+reportTypes[reportSelection].toLowerCase(),()=>viewReport(key,r)),tvButton("Mark reviewed",()=>action("reviewed")),tvButton("Dismiss",()=>action("dismissed")),tvButton("Delete report",()=>action("delete")));
list.append(card);
}
}
let reportLoad=0;
async function loadVideoReports(){
if(!currentUser||!isModerator)return;
const token=++reportLoad,uid=currentUser.uid;
const list=$("video-reports");
list.textContent="Loading reports…";
try{
const data=(await get(ref(db,"videoReports"))).val()||{};
if(token!==reportLoad||currentUser?.uid!==uid||!isModerator)return;
reportRows=Object.entries(data).filter(([,r])=>r&&typeof r==="object").sort((a,b)=>Number(b[1].createdAt)-Number(a[1].createdAt));
drawReports();
}catch(e){list.textContent="Could not load reports. "+e.message}
}
function setupReportTools(){
const select=$("report-category");reportReasons.forEach(x=>select.add(new Option(x,x)));
select.onchange=$("report-status").onchange=drawReports;
$("refresh-reports").onclick=loadVideoReports;
new MutationObserver(()=>{
if($("mod-view").style.display==="none"){
closeReportPreview();reportRows=[];reportLoad++;$("video-reports").replaceChildren();
}
}).observe($("mod-view"),{attributes:true,attributeFilter:["style"]});
}
setupReportTools();

async function openPlaylist(){
if(!currentUser){
return showMessage("You must be logged in.")
}

$("profile-menu").style.display="none";

cleanupDashboard();
cleanupVideo();
cleanupChannel();
cleanupVideos();

$("auth").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("ban-view").style.display="none";
$("dashboard-view").style.display="none";
const settingsView=$("settings-view");
if(settingsView) settingsView.style.display="none";
$("games-view").style.display="none";
$("game-player-view").style.display="none";

$("playlist-view").style.display="block";
tvTop("playlist-view");

await loadFavoritePlaylist();
}

async function loadFavoritePlaylist(){

if(!currentUser)return;

const list=$("favorite-playlist");

if(!list)return;

list.innerHTML=
'<p class="empty">Loading favorites...</p>';

try{

const snap=await get(ref(db,"videos"));

const videos=snap.val()||{};

const favorites=[];

for(const[id,video] of Object.entries(videos)){

if(!video)continue;

if(video.terminated)continue;

if(
video.banned&&
banIsActive(video.ban)
){
continue
}

if(
video.favoriteBy&&
video.favoriteBy[currentUser.uid]
){

favorites.push({
id,
...video
});

}

}

favorites.reverse();

list.innerHTML="";

if(!favorites.length){

list.innerHTML=
'<p class="empty">You have no favorite videos yet.</p>';

return
}

for(const video of favorites){

const item=document.createElement("div");

item.className="dashboard-video";
item.style.cursor="pointer";

const img=document.createElement("img");

img.className="thumbnail";
img.alt=video.title||"Video thumbnail";

loadThumbnailWithServerFallback(
img,
video
);

const info=document.createElement("div");

info.className="dashboard-video-info";

const title=document.createElement("div");

title.className="dashboard-video-title";

title.textContent=
video.title||"Untitled video";

const stats=document.createElement("div");

stats.className="dashboard-video-stats";

stats.textContent=
Number(video.views||0).toLocaleString()+
" views · "+
Number(video.likes||0).toLocaleString()+
" likes";

info.append(
title,
stats
);

item.append(
img,
info
);

item.onclick=async()=>{

$("playlist-view").style.display="none";

$("user-area").style.display="flex";

await openVideo(
video,
video.id
);

};

list.appendChild(item);

}

}catch(e){

console.error("Favorite playlist:",e);

list.innerHTML=
'<p class="empty">Could not load favorite videos.</p>';

showMessage(
"Could not load favorites: "+
e.message
);

}

}


$("save-premium-ring").onclick=async()=>{
if(!isPremium)return showMessage("A Premium subscription is required to customize your profile ring.");
const color=$("premium-ring-color").value;
if(!/^#[0-9a-f]{6}$/i.test(color))return showMessage("Choose a valid ring color.");
try{
await update(ref(db,"users/"+currentUser.uid),{premiumRingColor:color});
premiumRingColor=color;updatePremiumPresentation();
$("premium-ring-status").textContent="Ring color saved.";
showMessage("Premium ring color saved.");
}catch(error){showMessage("Could not save ring color: "+error.message);}
};

$("profile-button").onclick=toggleProfileMenu;
$("party-watch-menu-btn").onclick=()=>{
closeProfileMenu();
if(!currentUser)return showMessage("Sign in to use Party Watch.");
if(typeof window.thovidOpenPartyWatch==="function")window.thovidOpenPartyWatch();
else showMessage("Party Watch is still loading. Please refresh ThoVid.");
};
$("profile-menu").addEventListener("click",e=>{if(e.target.closest("button"))closeProfileMenu()});
$("dashboard-menu-btn").onclick=openDashboard;
$("settings-shortcut").onclick=openSettings;
$("profile-signout-btn").onclick=signOutUser;
$("dashboard-back").onclick=closeDashboard;
$("playlist-menu-btn").onclick=openPlaylist;

$("playlist-back").onclick=async()=>{

$("playlist-view").style.display="none";

if(!currentUser){
showAuth();
return
}

$("search-area").style.display="block";
$("user-area").style.display="flex";
$("app").style.display="block";

await checkChannel();
await loadProfileButton();
restoreCurrentMainTab();

};


function applySavedTheme(theme){
const selected=["light","dark","blue"].includes(theme)?theme:"light";
document.body.classList.toggle("dark-mode",selected==="dark");
document.body.classList.toggle("blue-mode",selected==="blue");
document.documentElement.style.background=selected==="dark"?"#111":selected==="blue"?"#0755a5":"#fafafa";
const selector=$("settings-theme");if(selector)selector.value=selected;
}


function applyPremiumRing(element){
if(!element)return;
element.classList.toggle("thovid-premium-ring",!!isPremium);
if(isPremium)element.style.setProperty("--thovid-premium-ring-color",premiumRingColor);
else element.style.removeProperty("--thovid-premium-ring-color");
}
async function applyChannelPremiumRing(element,channel){
if(!element||!channel?.ownerId)return;
if(currentUser&&channel.ownerId===currentUser.uid&&isPremium){
element.classList.add("thovid-premium-ring");
element.style.setProperty("--thovid-premium-ring-color",/^#[0-9a-f]{6}$/i.test(premiumRingColor)?premiumRingColor:"#f5b301");
return;
}
element.classList.remove("thovid-premium-ring");
element.style.removeProperty("--thovid-premium-ring-color");
let lastError=null;
for(const server of UPLOAD_SERVERS){
try{
const response=await fetch(server+"/premium/profile/"+encodeURIComponent(channel.ownerId),{cache:"no-store"});
if(!response.ok){
if(response.status>=500){lastError=new Error("HTTP "+response.status);continue;}
return;
}
const profile=await response.json();
if(profile.active){
element.classList.add("thovid-premium-ring");
element.style.setProperty("--thovid-premium-ring-color",/^#[0-9a-f]{6}$/i.test(profile.color||"")?profile.color:"#f5b301");
}
return;
}catch(error){lastError=error;}
}
if(lastError)console.warn("Could not load channel Premium ring from available API servers:",lastError.message);
}
function updatePremiumPresentation(){
const partyButton=$("party-watch-menu-btn");
if(partyButton)partyButton.style.display=(currentUser&&premiumStatusKnown&&isPremium)?"block":"none";
const multiButton=$("thovid-multichannel-menu");
if(multiButton){multiButton.style.display=(currentUser&&premiumStatusKnown&&isPremium)?"block":"none";if(currentUser&&typeof thovidSyncMultiChannelMenu==="function")void thovidSyncMultiChannelMenu();}
const themeEditors=["settings-channel-design-controls","premium-channel-design-controls"];
themeEditors.forEach(id=>{const el=$(id);if(el)el.style.display=(premiumStatusKnown&&isPremium)?"grid":"none";});
// Fail closed while a signed-in account's Premium status is still being checked.
// This prevents active Premium members from briefly seeing ads during login.
const hideAds=!!currentUser&&(!premiumStatusKnown||isPremium);
document.querySelectorAll(".home-ad-rail").forEach(rail=>{
rail.style.display=hideAds?"none":"";
});
applyPremiumRing($("profile-button"));
applyPremiumRing($("settings-profile-pic"));
// Re-check after Premium status resolves so non-Premium members get ads
// even when the account check finishes after the homepage first renders.
requestAnimationFrame(initThoVidDisplayAds);
}
async function tvFirstHealthyHost(){
const warm=tvRead("lastVideoHost",null);
if(warm&&Date.now()-warm.at<120000&&UPLOAD_SERVERS.includes(warm.host))return warm.host;
const ready=UPLOAD_SERVERS.map(async host=>{
const info=await tvProbe(host);
if(!info?.ok)throw Error("Host offline");
return host;
});
return Promise.race([Promise.any(ready).catch(()=>null),thovidSleep(1300).then(()=>null)]);
}
async function premiumApi(path,body){
if(!currentUser)throw new Error("Please sign in first.");
const token=await currentUser.getIdToken();
let lastError=null;
const preferred=path==="/premium/status"&&body===undefined?await tvFirstHealthyHost():null;
const premiumServers=preferred?[preferred,...UPLOAD_SERVERS.filter(h=>h!==preferred)]:UPLOAD_SERVERS;
for(const server of premiumServers){
try{
const controller=new AbortController();
const requestTimeout=setTimeout(()=>controller.abort(),30000);
let response;
try{
response=await fetch(server+path,{
method:body===undefined?"GET":"POST",
headers:{"Authorization":"Bearer "+token,"Content-Type":"application/json"},
body:body===undefined?undefined:JSON.stringify(body),
cache:"no-store",
signal:controller.signal
});
}finally{
clearTimeout(requestTimeout);
}
const data=await response.json().catch(()=>({}));
if(response.ok && data.success!==false)return data;
const error=new Error(data.error||"Premium request failed (HTTP "+response.status+").");
// 404/405 can mean this particular host is missing a Premium route.
// Try the remaining configured servers before treating the request as failed.
if(response.status===404 || response.status===405 || response.status===501){
lastError=error;
console.warn("ThoVid Premium: route unavailable on this host; trying next server:",server,error.message);
continue;
}
// Authentication, validation and permission errors are authoritative.
if(response.status<500 && response.status!==408 && response.status!==429){
error.thovidAuthoritative=true;
throw error;
}
lastError=error;
console.warn("ThoVid Premium: server failed, trying next host:",server,error.message);
}catch(error){
if(error && error.thovidAuthoritative)throw error;
lastError=error;
console.warn("ThoVid Premium: server unavailable, trying next host:",server,error.message);
}
}
throw new Error("Premium service unavailable on all "+UPLOAD_SERVERS.length+" servers. "+(lastError?.message||"No server responded."));
}
let tvPremiumLoading=null;
function refreshPremiumStatus(){
const uid=currentUser?.uid;
if(uid&&tvPremiumLoading?.uid===uid)return tvPremiumLoading.promise;
const entry={uid,promise:tvFetchPremiumStatus()};
tvPremiumLoading=entry;
const clear=()=>{if(tvPremiumLoading===entry)tvPremiumLoading=null};
entry.promise.then(clear,clear);return entry.promise;
}
async function tvFetchPremiumStatus(){
if(!currentUser){isPremium=false;premiumStatusKnown=true;premiumInfo=null;updatePremiumPresentation();return false;}
const checkingUid=currentUser.uid;
try{
const data=await premiumApi("/premium/status");
if(!currentUser||currentUser.uid!==checkingUid)return isPremium;
premiumInfo=data.premium||{};
premiumStatusKnown=true;
const expiryValue=Number(premiumInfo.expiresAt||0);
const expiryMillis=expiryValue>0&&expiryValue<1000000000000?expiryValue*1000:expiryValue;
isPremium=premiumInfo.active===true&&(!expiryValue||expiryMillis>Date.now());
if(premiumInfo.status==="EXPIRED" && premiumExpiryNoticeShownFor!==currentUser.uid){
premiumExpiryNoticeShownFor=currentUser.uid;
showMessage("Your ThoVid Premium subscription is over. Your 30-day Premium period has expired.");
}
const accountSnap=await get(ref(db,"users/"+currentUser.uid));
const account=accountSnap.val()||{};
premiumRingColor=/^#[0-9a-f]{6}$/i.test(account.premiumRingColor||"")?account.premiumRingColor:"#f5b301";
}catch(error){
console.warn("ThoVid Premium status could not be refreshed:",error.message);
// If the Premium service is unreachable, don't leave the homepage ad slots
// hidden forever. A failed lookup is not proof of an active Premium grant.
// Protected actions still require server-side authorization.
if(currentUser&&currentUser.uid===checkingUid){
premiumStatusKnown=true;
isPremium=false;
premiumInfo=null;
}
}
updatePremiumPresentation();

// loadVideos() can run immediately after sign-in, before the Premium lookup
// finishes. In that window premiumStatusKnown is false, so ad cards are
// intentionally withheld. Rebuild the homepage and current video search
// after the entitlement check so non-Premium accounts actually see ads.
if(currentUser && currentUser.uid===checkingUid){
try{
if(typeof loadVideos==="function")loadVideos();
const searchArea=document.getElementById("search-area");
const searchBox=document.getElementById("search-box");
if(searchArea && searchArea.style.display!=="none" && searchButton?.dataset.searchActive==="true" && searchBox?.value.trim()){
void searchSite();
}
}catch(adRefreshError){
console.warn("ThoVid ads could not refresh after Premium check:",adRefreshError);
}
}
return isPremium;
}
async function openPremium(){
try{thovidSetSimpleUrl("/premium",false,{thovidRoute:true,type:"premium"});}catch(routeError){console.warn("ThoVid Premium URL:",routeError);}
document.body.classList.remove("channels-tab-active");
if(!currentUser){showAuth();return showMessage("Sign in to view ThoVid Premium.");}
closeProfileMenu();
stopVideoPlayback();
cleanupDashboard();cleanupVideo();cleanupChannel();cleanupVideos();
["auth","app","user-area","channel-view","video-view","mod-view","ban-view","dashboard-view","playlist-view","settings-view","games-view","game-player-view","trendly-view","live-stream-view"].forEach(id=>{const el=$(id);if(el)el.style.display="none";});
$("search-area").style.display="none";
$("premium-view").style.display="block";
tvTop("premium-view");
setMainTab("premium-link");
$("premium-status").textContent="Checking your subscription...";
$("premium-admin-tools").style.display=isAdminUser()?"block":"none";
if(isAdminUser())void loadPremiumAdminList();
try{
await refreshPremiumStatus();
const removeButton=$("premium-remove-self");
if(removeButton)removeButton.style.display=(isPremium||!premiumStatusKnown)?"inline-block":"none";
if(isPremium){
const until=premiumInfo?.expiresAt?new Date(Number(premiumInfo.expiresAt)).toLocaleString():"";
$("premium-status").textContent="Premium is active"+(until?" · Next billing / expiry: "+until:"")+".";
}else if(premiumInfo?.status==="EXPIRED"){
const expiredAt=premiumInfo?.expiresAt?new Date(Number(premiumInfo.expiresAt)).toLocaleString():"";
$("premium-status").textContent="Your ThoVid Premium subscription is over."+(expiredAt?" It expired on "+expiredAt+".":"");
$("premium-message").textContent="Your 30-day Premium access has ended. You can make another payment to request a new 30-day period.";
}else{
$("premium-status").textContent="You do not currently have Premium.";
$("premium-message").textContent="Premium is activated by an administrator after payment is received and matched to your account.";
}
}catch(e){$("premium-status").textContent="Could not check Premium status."; $("premium-message").textContent=e.message;}
}
$("premium-remove-self")?.addEventListener("click",async()=>{
if(!currentUser)return showMessage("Please sign in again.");
const button=$("premium-remove-self");
if(!await askSiteConfirmation("Remove ThoVid Premium","Remove Premium from your account now? Your subscription benefits and ad-free access will end immediately.","Remove Premium",true))return;
if(button)button.disabled=true;
try{
const result=await premiumApi("/premium/remove",{});
isPremium=false;
premiumStatusKnown=true;
premiumInfo=result.premium||{active:false,status:"CANCELLED"};
updatePremiumPresentation();
if(button)button.style.display="none";
$("premium-status").textContent="ThoVid Premium has been removed from your account.";
$("premium-remove-message").textContent="Premium is no longer active.";
showMessage("ThoVid Premium removed.");
}catch(error){
console.error("Remove Premium:",error);
$("premium-remove-message").textContent="Could not remove Premium: "+(error.message||"Unknown error");
showMessage("Could not remove Premium: "+(error.message||"Unknown error"));
}finally{if(button)button.disabled=false;}
});

async function closePremium(){
$("premium-view").style.display="none";
if(currentUser){
$("search-area").style.display="block";
$("user-area").style.display="flex";
$("app").style.display="block";
await checkChannel();
await loadProfileButton();
restoreCurrentMainTab();
}else showAuth();
}

let thovIdPremiumPricing={weekly:1.25,monthly:5,discountPercent:0,dealLabel:""};
function renderThoVidPremiumPricing(){
const p=thovIdPremiumPricing,discount=Math.min(90,Math.max(0,Number(p.discountPercent)||0));
const money=n=>"$"+(Math.round(Number(n)*100)/100).toFixed(2)+" CAD";
const weekly=Math.max(0,Number(p.weekly)||0),monthly=Math.max(0,Number(p.monthly)||0);
const finalWeekly=weekly*(1-discount/100),finalMonthly=monthly*(1-discount/100);
const display=$("premium-pricing-display"),label=$("premium-deal-label");
if(display)display.innerHTML=discount>0?'<strong><s>'+money(weekly)+'</s> '+money(finalWeekly)+' per week | <s>'+money(monthly)+'</s> '+money(finalMonthly)+' per month ('+discount+'% off)</strong>':'<strong>'+money(weekly)+' per week | '+money(monthly)+' per month</strong>';
if(label)label.textContent=discount>0?(String(p.dealLabel||"Special ThoVid deal")+" — "+discount+"% off"):"";
const weeklyOption=$("premium-admin-duration")?.querySelector('option[value="7"]');
const monthlyOption=$("premium-admin-duration")?.querySelector('option[value="30"]');
if(weeklyOption)weeklyOption.textContent="7 days — "+money(finalWeekly);
if(monthlyOption)monthlyOption.textContent="30 days — "+money(finalMonthly);
}
onValue(ref(db,"siteContent/premiumPricing"),snap=>{
const value=snap.val()||{};
thovIdPremiumPricing={weekly:Number.isFinite(Number(value.weekly))?Number(value.weekly):1.25,monthly:Number.isFinite(Number(value.monthly))?Number(value.monthly):5,discountPercent:Math.min(90,Math.max(0,Number(value.discountPercent)||0)),dealLabel:String(value.dealLabel||"")};
renderThoVidPremiumPricing();
const w=$("admin-premium-weekly"),m=$("admin-premium-monthly"),d=$("admin-premium-discount"),l=$("admin-premium-deal-label");
if(w)w.value=thovIdPremiumPricing.weekly.toFixed(2);if(m)m.value=thovIdPremiumPricing.monthly.toFixed(2);if(d)d.value=thovIdPremiumPricing.discountPercent;if(l)l.value=thovIdPremiumPricing.dealLabel;
},error=>console.error("Premium pricing listener:",error));
document.getElementById("admin-save-premium-pricing")?.addEventListener("click",async()=>{
if(!isAdminUser())return;
const weekly=Number($("admin-premium-weekly").value),monthly=Number($("admin-premium-monthly").value),discountPercent=Number($("admin-premium-discount").value);
if(!Number.isFinite(weekly)||weekly<0||weekly>9999||!Number.isFinite(monthly)||monthly<0||monthly>9999||!Number.isFinite(discountPercent)||discountPercent<0||discountPercent>90)return showMessage("Enter valid prices and a discount from 0 to 90 percent.");
const value={weekly:Math.round(weekly*100)/100,monthly:Math.round(monthly*100)/100,discountPercent,dealLabel:String($("admin-premium-deal-label").value||"").trim().slice(0,80),updatedAt:Date.now(),updatedBy:currentUser.uid};
try{await set(ref(db,"siteContent/premiumPricing"),value);$("admin-premium-pricing-status").textContent="Premium prices and deal saved.";showMessage("Premium pricing and special deal updated.");}
catch(error){console.error("Premium pricing save:",error);$("admin-premium-pricing-status").textContent="Could not save: "+error.message;}
});

// Payments are made outside ThoVid. Weekly and monthly Premium prices are configurable.

async function loadPremiumAdminList(){
const list=$("premium-admin-list"),selector=$("premium-admin-account-select");
if(!list)return;
list.innerHTML='<p class="empty">Loading Premium accounts...</p>';
if(selector)selector.innerHTML='<option value="">Loading accounts...</option>';
try{
const data=await premiumApi("/premium/admin-list");
const entries=Array.isArray(data.entries)?data.entries:[];
if(selector){
const previous=selector.value;selector.replaceChildren();
const placeholder=document.createElement("option");placeholder.value="";placeholder.textContent=entries.length?"Choose a Premium account":"No Premium accounts found";selector.appendChild(placeholder);
entries.forEach(entry=>{const option=document.createElement("option");option.value=entry.uid;option.textContent=(entry.email||entry.channel||entry.uid)+" — "+(entry.status||(entry.active?"ACTIVE":"INACTIVE"));selector.appendChild(option);});
if(entries.some(entry=>entry.uid===previous))selector.value=previous;
}
list.innerHTML="";
if(!entries.length){list.innerHTML='<p class="empty">No Premium accounts yet.</p>';return;}
entries.forEach(entry=>{
const row=document.createElement("div");row.className="mod-row";
const info=document.createElement("span"),until=entry.expiresAt?new Date(entry.expiresAt).toLocaleString():"No expiry date";
info.textContent=(entry.email||entry.channel||entry.uid)+" — "+(entry.channel||"No channel")+" — "+(entry.status||(entry.active?"ACTIVE":"INACTIVE"))+" — "+entry.source+" — "+until;row.appendChild(info);
if((entry.status==="EXPIRED"||entry.status==="REVOKED")&&Number(entry.cleanupAt||0)>0){
const notice=document.createElement("small");
notice.style.cssText="display:block;margin:5px 0;color:#a33;font-weight:600";
const days=Math.max(0,Math.ceil((Number(entry.cleanupAt)-Date.now())/86400000));
notice.textContent=(entry.email||entry.channel||entry.uid)+(entry.status==="REVOKED"?" revoked. ":" Premium expired. ")+"This record will be removed in "+days+" day(s).";
row.appendChild(notice);
}
const choose=document.createElement("button");choose.type="button";choose.textContent="Select";
choose.onclick=()=>{if(selector)selector.value=entry.uid;const date=$("premium-admin-expiry-date");if(date&&entry.expiresAt){const d=new Date(Number(entry.expiresAt));date.value=[d.getFullYear(),String(d.getMonth()+1).padStart(2,"0"),String(d.getDate()).padStart(2,"0")].join("-");}$("premium-admin-expiry-message").textContent="Selected "+(entry.email||entry.channel||entry.uid)+".";selector?.scrollIntoView({behavior:"smooth",block:"center"});};
row.appendChild(choose);
if(entry.active){
const remove=document.createElement("button");remove.type="button";remove.textContent="Remove Premium";remove.className="site-box-danger";
remove.onclick=async()=>{if(!await askSiteConfirmation("Remove Premium","Remove Premium access from "+(entry.email||entry.channel||entry.uid)+"? This takes effect immediately.","Remove",true))return;remove.disabled=true;try{await premiumApi("/premium/admin-remove",{uid:entry.uid});await loadPremiumAdminList();$("premium-admin-message").textContent="Premium access removed.";}catch(error){remove.disabled=false;$("premium-admin-message").textContent="Could not remove Premium: "+error.message;}};
row.appendChild(remove);
}
list.appendChild(row);
});
}catch(error){list.textContent="Could not load Premium list: "+error.message;if(selector)selector.innerHTML='<option value="">Could not load accounts</option>';}
}
$("premium-admin-refresh").onclick=loadPremiumAdminList;
$("premium-admin-update-expiry")?.addEventListener("click",async()=>{
const uid=$("premium-admin-account-select")?.value,dateValue=$("premium-admin-expiry-date")?.value;
const message=$("premium-admin-expiry-message"),button=$("premium-admin-update-expiry");
if(!uid){message.textContent="Select a Premium account first.";return;}
if(!dateValue){message.textContent="Choose an expiry date.";return;}
const parts=dateValue.split("-").map(Number),expiresAt=new Date(parts[0],parts[1]-1,parts[2],23,59,59,999).getTime();
if(!Number.isFinite(expiresAt)||expiresAt<=Date.now()){message.textContent="Choose a future expiry date.";return;}
button.disabled=true;message.textContent="Updating expiry date...";
try{const result=await premiumApi("/premium/admin-update-expiry",{uid,expiresAt});message.textContent="Expiry updated to "+new Date(result.premium.expiresAt).toLocaleString()+".";await loadPremiumAdminList();if($("premium-admin-account-select"))$("premium-admin-account-select").value=uid;}
catch(error){message.textContent="Could not update expiry: "+error.message;}
finally{button.disabled=false;}
});

$("premium-admin-grant").onclick=async()=>{
const button=$("premium-admin-grant");
const target=$("premium-admin-target").value.trim();
if(!target)return showMessage("Enter an email or channel.");
button.disabled=true;
$("premium-admin-message").textContent="Granting Premium...";
try{
const durationDays=Number($("premium-admin-duration")?.value||30);
const result=await premiumApi("/premium/admin-grant",{target,durationDays});
const expiry=result.premium?.expiresAt?new Date(result.premium.expiresAt).toLocaleString():(durationDays===7?"7 days from activation":durationDays+" days from activation");
$("premium-admin-message").textContent="Premium granted for "+durationDays+" days. Expires: "+expiry;
$("premium-admin-target").value="";
}catch(error){$("premium-admin-message").textContent=error.message;}
finally{button.disabled=false;}
};
$("premium-back").onclick=async()=>{thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});await closePremium();};
$("premium-link").onclick=openPremium;

async function openSettings(){

if(!currentUser){
return showMessage("You must be logged in.")
}

if(!currentChannelId){
return showMessage("You must have a channel first.")
}

$("profile-menu").style.display="none";

stopVideoPlayback();
cleanupDashboard();
cleanupVideo();
cleanupChannel();
cleanupVideos();

try{

const snap=await get(
ref(db,"channels/"+currentChannelId)
);

if(!snap.exists()){
return showMessage("Your channel could not be found.")
}

const channel=snap.val()||{};
await refreshPremiumStatus();
const accountSnap=await get(ref(db,"users/"+currentUser.uid));
const account=accountSnap.val()||{};
premiumRingColor=/^#[0-9a-f]{6}$/i.test(account.premiumRingColor||"")?account.premiumRingColor:premiumRingColor;
$("premium-ring-color").value=premiumRingColor;
$("save-premium-ring").disabled=!isPremium;
$("premium-ring-status").textContent=isPremium?"Premium feature":"Premium membership required";
applyPremiumRing($("settings-profile-pic"));
applySavedTheme(account.theme||"light");
$("settings-birth-date").value=account.birthDate||"";
const notificationPrefs=account.notificationPreferences||{};
$("notify-party-watch").checked=notificationPrefs.partyWatch!==false;
$("notify-forums").checked=notificationPrefs.forums!==false;
$("notify-collaborations").checked=notificationPrefs.collaborations!==false;
$("notify-other").checked=notificationPrefs.other!==false;
$("notification-settings-status").textContent="";
const accountAge=getAgeFromBirthDate(account.birthDate);
$("settings-safesearch").checked=accountAge!==null&&accountAge<18?true:account.safeSearch===true;
$("settings-safesearch").disabled=accountAge!==null&&accountAge<18;
$("safesearch-status").textContent=$("settings-safesearch").checked?"On":"Off";

if(channel.terminated){
return showBanPage(
"terminated",
channel.terminationReason||"Content moderation"
)
}

if(channel.banned&&banIsActive(channel.ban)){
return showBanPage(
"channel",
channel.ban.reason||"Content moderation"
)
}

$("settings-channel-name").value=channel.name||"";
$("settings-channel-username").value=channel.username||"";
$("settings-theme").value=account.theme==="dark"?"dark":"light";
$("settings-channel-description").value =
typeof channel.description === "string"
? channel.description
: "";

const settingsPic=$("settings-profile-pic");
const settingsBanner=$("settings-banner-preview");
settingsBanner.src=channelArtworkImageUrl(channel,"banner");
settingsBanner.style.display=channelArtworkImageUrl(channel,"banner")?"block":"none";
settingsBanner.onerror=()=>{settingsBanner.removeAttribute("src");settingsBanner.style.display="none";};

settingsPic.src=channelArtworkImageUrl(channel,"profile");

settingsPic.onerror=()=>{
settingsPic.src=NO_PROFILE
};

$("auth").style.display="none";
$("search-area").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("ban-view").style.display="none";
$("dashboard-view").style.display="none";
$("playlist-view").style.display="none";
$("settings-view").style.display="block";
tvTop("settings-view");
thovidSetSimpleUrl("/settings",true,{thovidRoute:true,type:"settings"});


}catch(e){

console.error("Settings:",e);

showMessage(
"Could not open settings: "+e.message
)

}
}

async function closeSettings(){
thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});
const settingsView=$("settings-view");
if(settingsView){
settingsView.style.display="none";
}

if(!currentUser){
showAuth();
return
}

$("search-area").style.display="block";
$("user-area").style.display="flex";
$("app").style.display="block";

try{
await checkChannel();
await loadProfileButton();
restoreCurrentMainTab();

}catch(e){

console.error("Close settings:",e);

showMessage(
"Could not return to ThoVid: "+e.message
)

}
}


$("save-notification-settings")?.addEventListener("click",async()=>{
if(!currentUser)return showMessage("Sign in to save notification settings.");
const button=$("save-notification-settings");
button.disabled=true;
$("notification-settings-status").textContent="Saving...";
try{
await update(ref(db,"users/"+currentUser.uid+"/notificationPreferences"),{
partyWatch:$("notify-party-watch").checked,
forums:$("notify-forums").checked,
collaborations:$("notify-collaborations").checked,
other:$("notify-other").checked
});
$("notification-settings-status").textContent="Notification settings saved.";
startNotifications(currentUser.uid);
showMessage("Notification settings saved.");
}catch(error){
$("notification-settings-status").textContent="Could not save settings.";
showMessage("Could not save notification settings: "+error.message);
}finally{button.disabled=false;}
});

if($("save-channel-name")){
$("save-channel-name").onclick=async()=>{

if(!currentUser||!currentChannelId){
return showMessage("You must have a channel.")
}

const name=$("settings-channel-name").value.trim();

if(!name){
return showMessage("Enter a channel name.")
}

if(name.length>60){
return showMessage(
"Channel name must be 60 characters or less."
)
}

try{

await update(
ref(db,"channels/"+currentChannelId),
{name}
);

await update(
ref(db,"users/"+currentUser.uid),
{
channelName:name
}
);

showMessage("Channel name updated.");

await loadProfileButton();

}catch(e){

console.error("Channel name:",e);

showMessage(
"Could not update channel name: "+e.message
)

}
};

}


const saveChannelDescription = $("save-channel-description");

if (saveChannelDescription) {
saveChannelDescription.onclick = async () => {
if (!currentUser || !currentChannelId) {
return showMessage("You must have a channel.");
}

const description =
$("settings-channel-description").value.trim();

if (description.length > 5000) {
return showMessage(
"Description must be 5,000 characters or less."
);
}

saveChannelDescription.disabled = true;

try {
await update(
ref(db, "channels/" + currentChannelId),
{ description: description }
);

showMessage("Channel description saved!");
} catch (e) {
console.error("Channel description:", e);
showMessage(
"Could not save description: " +
(e.message || "Unknown error.")
);
} finally {
saveChannelDescription.disabled = false;
}
};
}

$("save-theme")?.addEventListener("click",async()=>{
if(!currentUser)return;
const theme=["light","dark","blue"].includes($("settings-theme").value)?$("settings-theme").value:"light";
applySavedTheme(theme);
try{await update(ref(db,"users/"+currentUser.uid),{theme});showMessage(theme==="dark"?"Dark mode enabled.":theme==="blue"?"Blue mode enabled across ThoVid.":"White mode enabled; colors reset.");}
catch(e){showMessage("Theme changed on this device, but could not sync to your account: "+e.message);}
});
$("save-channel-username")?.addEventListener("click",async()=>{
if(!currentUser||!currentChannelId)return showMessage("You must have a channel.");
let username=$("settings-channel-username").value.trim().replace(/^@+/,"").toLowerCase();
if(!/^[a-z0-9_]{3,30}$/.test(username))return showMessage("Username must be 3–30 characters using letters, numbers, or underscores.");
try{
const allChannelsSnap=await get(ref(db,"channels"));
const usernameTaken=Object.entries(allChannelsSnap.val()||{}).some(([id,c])=>id!==currentChannelId&&String(c?.username||"").toLowerCase()===username);
if(usernameTaken)return showMessage("That username is already taken. Choose another one.");
await update(ref(db,"channels/"+currentChannelId),{username});
await update(ref(db,"users/"+currentUser.uid),{channelUsername:username});
$("settings-channel-username").value=username;
showMessage("Channel username saved.");
}catch(e){showMessage("Could not save username: "+e.message);}
});

$("save-birth-date").onclick=async()=>{
if(!currentUser)return;
const birthDate=$("settings-birth-date").value;
const age=getAgeFromBirthDate(birthDate);
if(!birthDate||age===null||age<0||age>120)return showMessage("Enter a valid birth date.");
try{
const snap=await get(ref(db,"users/"+currentUser.uid));
const old=snap.val()||{};
await update(ref(db,"users/"+currentUser.uid),{
birthDate,
safeSearch:age<18?true:old.safeSearch===true
});
$("settings-safesearch").checked=age<18?true:old.safeSearch===true;
$("settings-safesearch").disabled=age<18;
$("safesearch-status").textContent=$("settings-safesearch").checked?"On":"Off";
showMessage("Birth date saved. SafeSearch is "+(age<18?"required for this account.":"available in settings."));
}catch(e){showMessage("Could not save birth date: "+e.message)}
};

$("settings-safesearch").onchange=async()=>{
const toggle=$("settings-safesearch");
if(!currentUser)return;
toggle.disabled=true;
try{
const snap=await get(ref(db,"users/"+currentUser.uid));
const account=snap.val()||{};
const age=getAgeFromBirthDate(account.birthDate);
const enabled=age!==null&&age<18?true:toggle.checked;
await update(ref(db,"users/"+currentUser.uid),{safeSearch:enabled});
toggle.checked=enabled;
$("safesearch-status").textContent=enabled?"On":"Off";
showMessage("SafeSearch "+(enabled?"enabled.":"disabled."));
}catch(e){
toggle.checked=!toggle.checked;
showMessage("Could not save SafeSearch: "+e.message);
}finally{
const snap=await get(ref(db,"users/"+currentUser.uid)).catch(()=>null);
const account=snap?.val()||{};
const age=getAgeFromBirthDate(account.birthDate);
toggle.disabled=age!==null&&age<18;
}
};

const settingsBack=$("settings-back");

if(settingsBack){
settingsBack.onclick=closeSettings;
}

$("add-moderator").onclick=async()=>{
if(!isAdmin)return showMessage("Only the administrator can add moderators.");

const email=normalizeEmail($("moderator-email").value);

if(!email)return showMessage("Enter an email.");

$("add-moderator").disabled=true;

try{
const user=await findUserByEmail(email);

if(!user)return showMessage("That user must log into ThoVid at least once first.");

if(email===ADMIN_EMAIL)return showMessage("The administrator is already an administrator.");

await set(ref(db,"moderators/"+user.uid),true);

$("moderator-email").value="";

showMessage("Moderator added.");

await loadModeratorList()
}catch(e){
console.error(e);
showMessage("Could not add moderator: "+e.message)
}finally{
$("add-moderator").disabled=false
}
};

async function loadModeratorList(){
if(!isAdmin)return;

const list=$("moderator-list");
list.innerHTML="<p>Loading...</p>";

try{
const snap=await get(ref(db,"moderators"));
const mods=snap.val()||{};

const ids=Object.keys(mods).filter(uid=>mods[uid]===true);

list.innerHTML="";

if(!ids.length){
list.innerHTML='<p class="empty">No moderators.</p>';
return
}

for(const uid of ids){
let email=uid;

try{
const u=await get(ref(db,"users/"+uid));
email=u.val()?.email||uid
}catch{}

const row=document.createElement("div");
row.className="mod-row";

const text=document.createElement("span");
text.textContent=email;

const remove=document.createElement("button");
remove.textContent="Remove";

remove.onclick=()=>showSiteBox(
"Remove Moderator",
"Remove "+email+" as a moderator?",
[
{text:"Cancel",action:closeSiteBox},
{
text:"Remove",
className:"site-box-danger",
action:async()=>{
await set(ref(db,"moderators/"+uid),null);
closeSiteBox();
showMessage("Moderator removed.");
await loadModeratorList()
}
}
]
);

row.append(text,remove);
list.appendChild(row)
}
}catch(e){
console.error(e);
list.innerHTML='<p class="empty">Could not load moderators.</p>'
}
}

function showBanPage(type,reason,terminatedAt){
cleanupDashboard();
cleanupVideo();
cleanupChannel();
cleanupVideos();

$("auth").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("mod-view").style.display="none";
$("dashboard-view").style.display="none";
const settingsView=$("settings-view");
if(settingsView) settingsView.style.display="none";

const title=
type==="terminated"
?"Account and channel terminated"
:type==="channel"
?"Channel banned"
:"Video banned";

$("ban-title").textContent=title;
const terminatedDate=Number(terminatedAt)>0?new Date(Number(terminatedAt)).toLocaleString():"Not available";
$("ban-reason-text").textContent=(reason||"No reason was provided.")+
(type==="terminated"?"\n\nYour channel and account have been terminated.\nTermination date: "+terminatedDate+"\nYour account will remain until a moderator manually deletes it.":"");
$("ban-view").style.display="block"
}

let channelBanTermsOpen=false;

async function showChannelBanTermsNotice(channelId,channel){
if(!currentUser||channelBanTermsOpen)return;
channelBanTermsOpen=true;
const ban=channel?.ban||{};
const banStamp=String(ban.createdAt||ban.expiresAt||"");
const overlay=$("site-box-container");
overlay.innerHTML="";
overlay.style.display="flex";
overlay.style.background="rgba(0,0,0,.65)";

const panel=document.createElement("div");
panel.className="site-box";
panel.setAttribute("role","dialog");
panel.setAttribute("aria-modal","true");
panel.style.width="min(520px,100%)";

const heading=document.createElement("div");
heading.className="site-box-title";
heading.textContent="Your channel ban has ended";

const message=document.createElement("div");
message.className="site-box-message";
message.textContent="Your "+(channel?.name||"channel")+" ban has expired. Before you can continue using ThoVid, you must review and accept the Terms of Service.\n\nReason for the ban: "+(ban.reason||"No reason was provided.");

const link=document.createElement("a");
link.href="https://sites.google.com/view/thovid/terms-of-service";
link.target="_blank";
link.rel="noopener noreferrer";
link.textContent="Read the Terms of Service";
link.style.display="inline-block";
link.style.margin="4px 0 12px";
link.style.color="#065fd4";

const label=document.createElement("label");
label.style.display="flex";
label.style.alignItems="flex-start";
label.style.gap="9px";
label.style.fontSize="13px";
label.style.lineHeight="1.45";
const agree=document.createElement("input");
agree.type="checkbox";
agree.style.width="auto";
agree.style.flexShrink="0";
const textNode=document.createElement("span");
textNode.textContent="I have reviewed and agree to follow the ThoVid Terms of Service.";
label.append(agree,textNode);

const buttons=document.createElement("div");
buttons.className="site-box-buttons";
const accept=document.createElement("button");
accept.type="button";
accept.className="site-box-primary";
accept.textContent="Accept and Continue";
accept.disabled=true;
agree.addEventListener("change",()=>{accept.disabled=!agree.checked;});
accept.onclick=async()=>{
if(!agree.checked||!currentUser?.uid)return;
accept.disabled=true;
try{
await set(ref(db,"users/"+currentUser.uid+"/channelBanTermsAccepted/"+channelId),banStamp);
channelBanTermsOpen=false;
closeSiteBox();
await checkChannel();
}catch(e){
console.error("CHANNEL BAN TERMS:",e);
accept.disabled=false;
showMessage("Could not save your Terms of Service acceptance: "+e.message);
}
};
panel.append(heading,message,link,label,buttons);
buttons.appendChild(accept);
overlay.appendChild(panel);
}

async function findMyChannels(){
if(!currentUser)return[];

const snap=await get(ref(db,"channels"));
const channels=snap.val()||{};

const email=normalizeEmail(currentUser.email);

return Object.entries(channels).filter(([id,c])=>
c&&
(c.ownerId===currentUser.uid||
normalizeEmail(c.ownerEmail)===email)
)
}

async function checkCreatorBans(){
if(!currentUser)return false;

try{
const channels=await findMyChannels();

for(const[,c]of channels){

if(c?.terminated){
showBanPage("terminated",c.terminationReason,c.terminatedAt);
return true
}

if(c?.banned&&banIsActive(c.ban)){
showBanPage("channel",c.ban.reason);
return true
}
}

return false
}catch(e){
console.error("Ban check:",e);
return false
}
}

async function showCreatorVideoBanNotice(){
if(!currentUser)return;

try{
const snap=await get(ref(db,`users/${currentUser.uid}/notifications`));
const records=snap.val()||{};
const active=[];

// Takedown notices are also written to the account notification path,
// which the signed-in owner can read. Do not read moderationBans here.
for(const[id,r]of Object.entries(records)){
// Firebase acknowledgement is authoritative across browsers and devices.
// Keep old notices visible until their owner has explicitly accepted them.
if(r?.type==="takedown"&&r?.title==="Your video was removed"&&!r?.acknowledgedAt){
active.push({id,...r,createdAt:Number(r.createdAt||0),reason:r.reason||r.message||"",videoTitle:r.videoTitle||"Untitled"})
}
}

if(!active.length)return;

active.sort((a,b)=>
Number(a.createdAt||0)-
Number(b.createdAt||0)
);

// Show each removal once on this device; keep the Firebase record as a permanent audit trail.
const pending=active.filter(r=>{
const acknowledgementKey=currentUser.uid+":"+r.id+":"+String(r.createdAt);
if(acknowledgedRemovalNotices.has(acknowledgementKey))return false;
try {
return localStorage.getItem("thovid-removal-ack:"+currentUser.uid+":"+r.id) !== String(r.createdAt);
} catch (_) {
return true;
}
});
if(!pending.length || videoNoticeOpen)return;
const r=pending[0];
videoNoticeOpen=true;

// Show a clear acknowledgement dialog after a moderator takes down a video.
// The dimmed backdrop and compact panel intentionally keep the user in context.
const overlay=$("site-box-container");
overlay.innerHTML="";
overlay.style.background="rgba(0,0,0,.58)";

const panel=document.createElement("div");
panel.className="site-box";
panel.setAttribute("role","dialog");
panel.setAttribute("aria-modal","true");
panel.setAttribute("aria-labelledby","video-takedown-heading");
panel.style.width="min(520px, 100%)";
panel.style.maxHeight="min(85vh, 720px)";
panel.style.overflowY="auto";

const heading=document.createElement("div");
heading.className="site-box-title";
heading.id="video-takedown-heading";
heading.textContent="Your video has been taken down.";

const message=document.createElement("div");
message.className="site-box-message";
message.textContent=`Video: ${r.videoTitle||"Untitled"}\n\nReason: ${r.reason||"No reason was provided by the moderation team."}`;

const termsHeading=document.createElement("h3");
termsHeading.textContent="Terms of Service";
termsHeading.style.margin="14px 0 6px";

const terms=document.createElement("p");
terms.style.fontSize="13px";
terms.style.lineHeight="1.5";
terms.textContent="Please review the ThoVid Terms of Service. By continuing, you acknowledge that your video was removed under our content moderation rules and agree to follow the Terms of Service when using ThoVid.";

const termsLink=document.createElement("a");
termsLink.href="https://sites.google.com/view/thovid/terms-of-service";
termsLink.target="_blank";
termsLink.rel="noopener noreferrer";
termsLink.textContent="Read the Terms of Service";
termsLink.style.color="#065fd4";
termsLink.style.display="inline-block";
termsLink.style.marginBottom="12px";

const label=document.createElement("label");
label.style.display="flex";
label.style.alignItems="flex-start";
label.style.gap="9px";
label.style.fontSize="13px";
label.style.lineHeight="1.45";
label.style.marginTop="8px";

const agree=document.createElement("input");
agree.type="checkbox";
agree.style.width="auto";
agree.style.flexShrink="0";
agree.style.marginTop="2px";

const agreeText=document.createElement("span");
agreeText.textContent="I agree that I have reviewed and will follow the ThoVid Terms of Service.";
label.append(agree,agreeText);

const buttons=document.createElement("div");
buttons.className="site-box-buttons";
const continueButton=document.createElement("button");
continueButton.type="button";
continueButton.className="site-box-primary";
continueButton.textContent="Continue";
continueButton.disabled=true;
// Keep the button state synchronized even when the user clicks the label text.
agree.addEventListener("change", () => {
continueButton.disabled = !agree.checked;
});
agree.addEventListener("input", () => {
continueButton.disabled = !agree.checked;
});
label.style.cursor = "pointer";
agree.style.cursor = "pointer";
continueButton.disabled = true;
continueButton.addEventListener("click", async () => {
if (!agree.checked) {
showMessage("Please check the agreement box before continuing.");
return;
}
if (!currentUser?.uid) {
showMessage("Your sign-in session expired. Please sign in again to acknowledge this notice.");
return;
}

const uid = currentUser.uid;
const noticeId = String(r.id);
const createdAt = String(r.createdAt);
const acknowledgementKey = uid + ":" + noticeId + ":" + createdAt;

// Persist acceptance in Firebase first so it follows the account across devices.
// Do not dismiss the notice if Firebase rejects the write.
continueButton.disabled = true;
try {
await update(ref(db, "users/" + uid + "/notifications/" + noticeId), {
acknowledgedAt: Date.now(),
termsAccepted: true
});

acknowledgedRemovalNotices.add(acknowledgementKey);
try {
localStorage.setItem("thovid-removal-ack:" + uid + ":" + noticeId, createdAt);
} catch (storageError) {
console.warn("Could not persist the local video-removal acknowledgement:", storageError);
}

videoNoticeOpen = false;
closeSiteBox();
setTimeout(() => {
showCreatorVideoBanNotice().catch(error =>
console.warn("Could not load the next video-removal notice:", error)
);
}, 0);
} catch (error) {
console.error("VIDEO REMOVAL ACKNOWLEDGEMENT:", error);
continueButton.disabled = false;
showMessage("Could not save your acceptance to your account. Please try again. " + (error.message || ""));
}
});
buttons.appendChild(continueButton);

panel.append(heading,message,termsHeading,terms,termsLink,label,buttons);
overlay.appendChild(panel);
overlay.style.display="flex";
}catch(e){
videoNoticeOpen=false;
console.error("VIDEO BAN NOTICE:",e)
}
}

function updateBanDurationVisibility(){
const isChannel=$("ban-type").value==="channel";
$("channel-ban-duration").style.display=isChannel?"block":"none";
const action=$("channel-ban-action")?.value||"days";
const daysWrap=$("channel-ban-days-wrap");
const terminationNote=$("channel-termination-note");
if(daysWrap)daysWrap.style.display=isChannel&&action==="days"?"block":"none";
if(terminationNote)terminationNote.style.display=isChannel&&action==="terminated"?"block":"none";
$("ban-days").disabled=!isChannel||action!=="days";
$("ban-content-btn").textContent=!isChannel?"Permanently Remove Video":(action==="terminated"?"Terminate Channel":"Ban Channel");
}

function startModerationNotices(uid){
if(moderationNoticesUnsubscribe)moderationNoticesUnsubscribe();
if(!uid)return;
moderationNoticesUnsubscribe=onValue(ref(db,"users/"+uid+"/notifications"),snap=>{
if(currentUser?.uid===uid && Object.values(snap.val()||{}).some(n=>n?.type==="takedown"&&n?.title==="Your video was removed")){
showCreatorVideoBanNotice().catch(e=>console.warn("Could not show video-removal notice:",e));
}
},e=>console.warn("Could not listen for video-removal notices:",e));
}

async function loadModerationTargets(){
if(!isModerator)return;

try{
const[vSnap,cSnap]=await Promise.all([
get(ref(db,"videos")),
get(ref(db,"channels"))
]);

const videos=vSnap.val()||{};
const channels=cSnap.val()||{};

const target=$("ban-target");
const unban=$("unban-target");
const warningTarget=$("warning-target");

target.innerHTML="";
unban.innerHTML='<option value="">Select banned content</option>';
warningTarget.innerHTML='<option value="">Select video</option>';

const type=$("ban-type").value;
updateBanDurationVisibility();

const first=document.createElement("option");
first.value="";
first.textContent=
type==="video"
?"Select video"
:"Select channel";

target.appendChild(first);

let activeCount=0;
let bannedCount=0;

for(const[id,v]of Object.entries(videos)){
if(!v)continue;

if(
!v.terminated&&
!(v.banned&&banIsActive(v.ban))
){
const warningOption=document.createElement("option");

warningOption.value=id;

const warningLabels=[];

if(v.contentWarning){
warningLabels.push(
String(v.contentWarning)
.split(",")
.filter(Boolean)
.map(x=>{
const names={
language:"Language",
violence:"Violence",
disturbing:"Disturbing",
sexual:"Sexual references",
other:"Other"
};
return names[x]||x
})
.join(", ")
)
}

warningOption.textContent=
(v.title||"Untitled")+
" — "+
id+
(warningLabels.length
?" ["+warningLabels.join(", ")+"]"
:"");

warningTarget.appendChild(warningOption)
}


if(
type==="video"&&
!v.terminated&&
!(v.banned&&banIsActive(v.ban))
){
const o=document.createElement("option");
o.value=id;
o.textContent=(v.title||"Untitled")+" — "+id;
target.appendChild(o);
activeCount++
}
}

for(const[id,c]of Object.entries(channels)){
if(!c)continue;

if(c.banned&&banIsActive(c.ban)){
const o=document.createElement("option");
o.value="channel:"+id;
o.textContent="Channel: "+(c.name||"Unnamed")+" — "+id;
unban.appendChild(o);
bannedCount++
}

if(
!c.terminated&&
!(c.banned&&banIsActive(c.ban))
){
const o=document.createElement("option");
o.value=id;
o.textContent=(c.name||"Unnamed Channel")+" — "+id;

if(type==="channel"){
target.appendChild(o);
activeCount++;
}

}
}

if(!activeCount){
const o=document.createElement("option");
o.value="";
o.textContent="No available targets";
target.appendChild(o)
}

if(!bannedCount){
const o=document.createElement("option");
o.value="";
o.textContent="No active banned content";
unban.appendChild(o)
}

}catch(e){
console.error(e);
showMessage("Could not load moderation data: "+e.message)
}
}

$("warning-target").onchange=async()=>{
if(!isModerator)return;

const id=$("warning-target").value;
if($("content-warning-message"))$("content-warning-message").value="";

for(const checkbox of document.querySelectorAll(".content-warning-option")){
checkbox.checked=false
}

if(!id)return;

try{
const snap=await get(ref(db,"videos/"+id));

if(!snap.exists()){
return showMessage("That video no longer exists.")
}

const video=snap.val()||{};

$("content-warning-message").value=video.moderationMessage||"";
const warnings=String(video.contentWarning||"")
.split(",")
.map(x=>x.trim())
.filter(Boolean);

for(const checkbox of document.querySelectorAll(".content-warning-option")){
checkbox.checked=warnings.includes(checkbox.value)
}

}catch(e){
console.error("CONTENT WARNING LOAD:",e);
showMessage("Could not load the video's warning: "+e.message)
}
};

$("save-content-warning-btn").onclick=async()=>{
if(!currentUser||!isModerator){
return showMessage("You are not a moderator.")
}

const id=$("warning-target").value;

if(!id){
return showMessage("Select a video.")
}

const warnings=
Array.from(
document.querySelectorAll(".content-warning-option:checked")
).map(x=>x.value);

try{
const snap=await get(ref(db,"videos/"+id));

if(!snap.exists()){
return showMessage("That video no longer exists.")
}

const video=snap.val()||{};

if(video.terminated){
return showMessage("That video is terminated.")
}

if(video.banned&&banIsActive(video.ban)){
return showMessage("That video is banned.")
}

await update(
ref(db,"videos/"+id),
{
contentWarning:warnings.length?warnings.join(","):null,
moderationMessage:$("content-warning-message").value.trim()||null
}
);

showMessage(
warnings.length
?"Content warning saved."
:"Content warning removed."
);

await loadModerationTargets();

$("warning-target").value=id;

for(const checkbox of document.querySelectorAll(".content-warning-option")){
checkbox.checked=warnings.includes(checkbox.value)
}

}catch(e){
console.error("CONTENT WARNING SAVE:",e);

showMessage(
e.code==="PERMISSION_DENIED"
?"Firebase denied the warning update. Your Realtime Database Rules must allow moderators to update videos."
:"Could not save content warning: "+e.message
)
}
};

$("clear-content-warning-btn").onclick=async()=>{
if(!currentUser||!isModerator){
return showMessage("You are not a moderator.")
}

const id=$("warning-target").value;

if(!id){
return showMessage("Select a video.")
}

showSiteBox(
"Remove Content Warning",
"Remove the content warning from this video?",
[
{
text:"Cancel",
action:closeSiteBox
},
{
text:"Remove Warning",
className:"site-box-primary",
action:async()=>{
try{
await update(
ref(db,"videos/"+id),
{
contentWarning:null,
moderationMessage:null
}
);

for(const checkbox of document.querySelectorAll(".content-warning-option")){
checkbox.checked=false
}

closeSiteBox();

showMessage("Content warning removed.");

await loadModerationTargets();

}catch(e){
console.error("CONTENT WARNING REMOVE:",e);
showMessage("Could not remove warning: "+e.message)
}
}
}
]
);
};

$("ban-type").onchange=()=>{updateBanDurationVisibility();loadModerationTargets()};
$("channel-ban-action")?.addEventListener("change",updateBanDurationVisibility);
updateBanDurationVisibility();


async function loadTerminatedAccounts(){
const out=$("terminated-accounts-list");
if(!out)return;
if(!currentUser||!isModerator){out.textContent="Moderator access required.";return;}
out.innerHTML='<p class="empty">Loading terminated accounts...</p>';
try{
const snap=await get(ref(db,"channels"));
const channels=snap.val()||{};
const entries=Object.entries(channels).filter(([id,c])=>c&&c.terminated===true);
entries.sort((a,b)=>Number(b[1].terminatedAt||0)-Number(a[1].terminatedAt||0));
out.innerHTML="";
if(!entries.length){out.innerHTML='<p class="empty">No terminated accounts.</p>';return;}
for(const [channelId,channel] of entries){
const row=document.createElement("div");
row.className="mod-row";
row.style.alignItems="flex-start";
const info=document.createElement("div");
info.style.flex="1";
const name=document.createElement("strong");
name.textContent=channel.name||"Unnamed channel";
const detail=document.createElement("div");
detail.style.fontSize="12px";
detail.style.color="#666";
const when=Number(channel.terminatedAt)>0?new Date(Number(channel.terminatedAt)).toLocaleString():"Termination time not recorded";
detail.textContent="Terminated: "+when+" · Channel ID: "+channelId+" · Owner UID: "+(channel.ownerId||"Unknown");
const reason=document.createElement("div");
reason.style.fontSize="13px";
reason.textContent="Reason: "+(channel.terminationReason||"No reason provided");
info.append(name,detail,reason);
const del=document.createElement("button");
del.type="button";
del.className="site-box-danger";
del.textContent="Delete Account Data";
del.onclick=()=>deleteTerminatedAccountData([{channelId,channel}],del);
row.append(info,del);
out.appendChild(row);
}
}catch(e){
console.error("LOAD TERMINATED ACCOUNTS:",e);
out.textContent="Could not load terminated accounts: "+e.message;
}
}

async function deleteTerminatedAccountData(entries,clickedButton=null){
if(!currentUser||!isModerator)return showMessage("Moderator access required.");
if(!Array.isArray(entries)||!entries.length)return;

const owners=new Map();
for(const entry of entries){
const ownerUid=String(entry.channel?.ownerId||"").trim();
const channelId=String(entry.channelId||"").trim();
if(!channelId||!ownerUid){
return showMessage("A selected terminated channel is missing its owner UID. No account data was deleted.");
}
if(!owners.has(ownerUid))owners.set(ownerUid,channelId);
}

const promptText=owners.size===1
?"Permanently delete this terminated account, its Firebase Authentication user, all owned ThoVid records, and its uploaded Google Drive media? This cannot be undone."
:"Permanently delete "+owners.size+" terminated accounts, their Firebase Authentication users, all owned ThoVid records, and uploaded Google Drive media? This cannot be undone.";
if(!await askSiteConfirmation("Permanently Delete Account Data",promptText,"Delete Permanently",true))return;

const bulkButton=$("delete-all-terminated-accounts");
if(bulkButton)bulkButton.disabled=true;
if(clickedButton)clickedButton.disabled=true;

let deleted=0;
try{
if(!currentUser)throw new Error("Your moderator session ended. Sign in again.");
const deleteOnAvailableServer=channelId=>mediaRequest("/moderation/delete-terminated-account",{channelId});
for(const [ownerUid,channelId] of owners){
try{
await deleteOnAvailableServer(channelId);
deleted++;
}catch(error){
throw new Error(error.message+" Accounts deleted before this error: "+deleted+".");
}
}

showMessage(deleted===1
?"Terminated account, Firebase Authentication user, ThoVid records, and uploaded media deleted."
:deleted+" terminated accounts, Firebase Authentication users, ThoVid records, and uploaded media deleted.");
await loadTerminatedAccounts();
await loadModerationTargets();
}catch(e){
console.error("DELETE TERMINATED ACCOUNT DATA:",e);
showMessage("Could not finish account deletion: "+e.message);
await loadTerminatedAccounts();
}finally{
if(bulkButton)bulkButton.disabled=false;
if(clickedButton)clickedButton.disabled=false;
}
}

$("refresh-terminated-accounts")?.addEventListener("click",loadTerminatedAccounts);
$("delete-all-terminated-accounts")?.addEventListener("click",async()=>{
if(!currentUser||!isModerator)return showMessage("Moderator access required.");
try{
const snap=await get(ref(db,"channels"));
const channels=snap.val()||{};
const entries=Object.entries(channels)
.filter(([channelId,c])=>c&&c.terminated===true)
.map(([channelId,channel])=>({channelId,channel}));
if(!entries.length)return showMessage("There are no terminated accounts to delete.");
await deleteTerminatedAccountData(entries);
}catch(e){
console.error("DELETE ALL TERMINATED:",e);
showMessage("Could not prepare the delete-all action: "+e.message);
}
});

$("ban-content-btn").onclick=async()=>{
if(!currentUser||!isModerator)return showMessage("You are not a moderator.");
const type=$("ban-type").value;
const target=$("ban-target").value;
const reason=$("ban-reason").value.trim();
if(!target)return showMessage("Select content to moderate.");
if(!reason)return showMessage("Enter a reason.");

const action=type==="video"?"remove":(($("channel-ban-action")?.value||"days")==="terminated"?"terminate":"ban");
let days=0;
if(type==="channel"&&action==="ban"){
const value=$("ban-days").value.trim();
days=Number(value);
if(value===""||!Number.isInteger(days)||days<1||days>3650)
return showMessage("Ban days must be a whole number between 1 and 3650.");
}
if(type==="channel"&&action==="terminate"){
const confirmed=await askSiteConfirmation(
"Terminate Channel",
"Terminate this channel and permanently delete its profile picture and banner? Its videos will be hidden, while uploaded video files are preserved until a moderator separately deletes the account data.",
"Terminate",
true
);
if(!confirmed)return;
}

const button=$("ban-content-btn");
button.disabled=true;
try{
const result=await mediaRequest("/moderation/apply-content-action",{type,target,action,reason,days});
if(action==="terminate"&&result.artworkWarning){
try{
await mediaRequest("/moderation/cleanup-terminated-channel-artwork",{channelId:target});
result.artworkWarning="";
}catch(error){result.artworkWarning=" Artwork cleanup incomplete. "+error.message;}
}
tvChannelCache.clear();tvCardsAt=0;
$("ban-reason").value="";
$("ban-days").value="3";
$("ban-target").value="";
showMessage(type==="video"
?"Video permanently removed and its owner notified."
:(action==="terminate"
?"Channel terminated. "+Number(result.matchedVideos||0)+" video(s) hidden. Uploaded video files were preserved for the separate account-deletion process."+String(result.artworkWarning||"")
:"Channel banned for "+days+" day"+(days===1?"":"s")+". The owner must accept the Terms of Service after the ban expires."));
await loadModerationTargets();
if(action==="terminate")await loadTerminatedAccounts();
}catch(e){
console.error("BAN / TERMINATE ERROR:",e);
showMessage("Could not complete moderation action: "+(e.message||"Unknown error"));
}finally{
button.disabled=false;
}
}

$("unban-content-btn").onclick=async()=>{
if(!currentUser||!isModerator){
return showMessage("You are not a moderator.")
}

const value=$("unban-target").value;

if(!value){
return showMessage("Select banned content.")
}

const parts=value.split(":");
const type=parts[0];
const id=parts.slice(1).join(":");

if(!id){
return showMessage("Invalid banned content.")
}

if(type!=="channel"){
return showMessage("Only channel bans can be reversed. Removed videos cannot be restored.")
}

const path=(type==="video"?"videos/":"channels/")+id;

try{
const snap=await get(ref(db,path));

if(!snap.exists()){
return showMessage("That content no longer exists.")
}

const item=snap.val()||{};

showSiteBox(
"Unban Content",
"Remove the ban from this "+type+"?",
[
{
text:"Cancel",
action:closeSiteBox
},
{
text:"Unban",
className:"site-box-primary",
action:async()=>{
const changes={};

changes[path+"/banned"]=null;
changes[path+"/ban"]=null;

if(type==="video"&&item.ownerId){
changes["moderationBans/"+item.ownerId+"/"+id]=null
}

await update(ref(db),changes);

closeSiteBox();

tvStudio("recordUnban",{id}).catch(()=>showMessage("Unbanned, but could not log this action."));showMessage("Content unbanned successfully.");

await loadModerationTargets()
}
}
]
)

}catch(e){
console.error(e);
showMessage("Could not unban content: "+e.message)
}
};

$("moderation-search-btn").onclick=searchModeration;

$("moderation-search").addEventListener("keydown",e=>{
if(e.key==="Enter")searchModeration()
});

async function searchModeration(){
if(!isModerator){
return showMessage("You are not a moderator.")
}

const q=$("moderation-search").value.trim().toLowerCase();
const out=$("moderation-search-results");

if(!q){
out.innerHTML="<p>Type something to search.</p>";
return
}

out.innerHTML="<p>Searching...</p>";

try{
const[vSnap,cSnap]=await Promise.all([
get(ref(db,"videos")),
get(ref(db,"channels"))
]);

const videos=vSnap.val()||{};
const channels=cSnap.val()||{};

out.innerHTML="";

let found=false;

for(const[id,v]of Object.entries(videos)){
if(!v)continue;

const text=
String(v.title||"")+" "+
String(v.ownerEmail||"")+" "+
id;

if(!text.toLowerCase().includes(q))continue;

found=true;

const row=document.createElement("div");
row.className="mod-row";

const info=document.createElement("span");

const status=
v.banned&&banIsActive(v.ban)
?" [BANNED]"
:"";

info.textContent=
"Video: "+
(v.title||"Untitled")+
" — "+
id+
status;

const buttons=document.createElement("div");

if(v.banned&&banIsActive(v.ban)){
const banBtn=document.createElement("button");
banBtn.textContent="Banned";
banBtn.disabled=true;
buttons.appendChild(banBtn);
}else{
const banBtn=document.createElement("button");
banBtn.textContent="Ban";

banBtn.onclick=async()=>{
$("ban-type").value="video";
await loadModerationTargets();
$("ban-target").value=id;
$("ban-reason").focus()
};

buttons.appendChild(banBtn);
}

const warningBtn=document.createElement("button");
warningBtn.textContent="Add Warning";

warningBtn.onclick=async()=>{
try{
$("warning-target").value=id;

$("warning-target").dispatchEvent(
new Event("change")
);

$("warning-target").scrollIntoView({
behavior:"smooth",
block:"center"
});

showMessage("Video selected for content warning.");

}catch(e){
console.error("WARNING SELECT:",e);
showMessage("Could not select video: "+e.message)
}
};

buttons.appendChild(warningBtn);

row.append(info,buttons);
out.appendChild(row)
}

for(const[id,c]of Object.entries(channels)){
if(!c)continue;

const text=
String(c.name||"")+" "+
String(c.ownerEmail||"")+" "+
id;

if(!text.toLowerCase().includes(q))continue;

found=true;

const row=document.createElement("div");
row.className="mod-row";

const info=document.createElement("span");

const status=
c.banned&&banIsActive(c.ban)
?" [BANNED]"
:"";

info.textContent=
"Channel: "+
(c.name||"Unnamed")+
" — "+
id+
status;

const btn=document.createElement("button");

if(c.banned&&banIsActive(c.ban)){
btn.textContent="Banned";
btn.disabled=true
}else{
btn.textContent="Ban";

btn.onclick=async()=>{
$("ban-type").value="channel";
await loadModerationTargets();
$("ban-target").value=id;
$("ban-reason").focus()
}
}

row.append(info,btn);
out.appendChild(row)
}

if(!found){
out.innerHTML='<p class="empty">No moderation results found.</p>'
}

}catch(e){
console.error(e);
out.innerHTML=
'<p>Search failed: '+
escapeHtml(e.message)+
'</p>'
}
}

// Admin-only controls are gated in the UI; database security rules must also protect these paths.
const adminBtn=document.getElementById("admin-open-btn"),adminPanel=document.getElementById("admin-panel");
adminBtn?.addEventListener("click",async()=>{
if(!isAdmin)return;
adminPanel.style.display="block";
void loadAdminAccessList();
try{
const [adSnap,timerSnap]=await Promise.all([
get(ref(db,"siteContent/homeSidebarAd")),
get(ref(db,"siteContent/globalTimer"))
]);
const ad=adSnap.val()||{};
document.getElementById("admin-sidebar-label").value=ad.label||"";
document.getElementById("admin-sidebar-content").value=ad.content||"";
const timer=timerSnap.val();
const dateInput=document.getElementById("admin-timer-datetime");
if(timer&&Number.isFinite(Number(timer.endAt))&&Number(timer.endAt)>0){
const localDate=new Date(Number(timer.endAt)-new Date().getTimezoneOffset()*60000);
dateInput.value=localDate.toISOString().slice(0,16);
document.getElementById("admin-timer-message").value=typeof timer.message==="string"?timer.message:"";
document.getElementById("admin-timer-size").value=["small","medium","title"].includes(timer.size)?timer.size:"small";
}else{
dateInput.value="";
document.getElementById("admin-timer-message").value="";
document.getElementById("admin-timer-size").value="small";
}
}catch(error){
console.error("Could not load admin settings:",error);
showMessage("Could not load admin settings. Check your Firebase connection and read rules.");
}
});
document.getElementById("admin-close-btn")?.addEventListener("click",()=>adminPanel.style.display="none");
document.getElementById("admin-send-announcement")?.addEventListener("click",async()=>{
if(!isAdmin)return;
const title=document.getElementById("admin-announcement-title").value.trim();
const message=document.getElementById("admin-announcement-message").value.trim();
if(!title||!message)return showMessage("Enter an announcement title and message.");
const button=document.getElementById("admin-send-announcement");button.disabled=true;
try{
const announcementRef=push(ref(db,"siteContent/announcements"));
await set(announcementRef,{title:title.slice(0,120),message:message.slice(0,1000),createdAt:Date.now(),sender:"ThoVid Admin"});
document.getElementById("admin-announcement-title").value="";
document.getElementById("admin-announcement-message").value="";
showMessage("Announcement published for all connected ThoVid users.");
}catch(error){console.error("Announcement send failed:",error);showMessage("Could not send announcement. Check Firebase write rules: "+error.message);}
finally{button.disabled=false;}
});
document.getElementById("admin-save-sidebar")?.addEventListener("click",async()=>{
if(!isAdminUser())return;
try{
await set(ref(db,"siteContent/homeSidebarAd"),{
label:document.getElementById("admin-sidebar-label").value,
content:document.getElementById("admin-sidebar-content").value
});
showMessage("Sidebar updated.");
}catch(error){console.error("Sidebar save failed:",error);showMessage("Could not save the sidebar. Check Firebase write rules.");}
});
document.getElementById("admin-save-beta")?.addEventListener("click",async()=>{
if(!isAdminUser())return;
try{
await set(ref(db,"siteContent/betaLabel"),document.getElementById("admin-beta-text").value);
showMessage("Label updated.");
}catch(error){console.error("Label save failed:",error);showMessage("Could not save the label. Check Firebase write rules.");}
});
document.getElementById("admin-save-timer")?.addEventListener("click",async()=>{
if(!isAdminUser())return;
const date=document.getElementById("admin-timer-datetime").value;
const endAt=new Date(date).getTime();
if(!date||!Number.isFinite(endAt)||endAt<=0)return showMessage("Choose a valid timer end date and time.");
const data={
endAt,
message:document.getElementById("admin-timer-message").value,
size:document.getElementById("admin-timer-size").value
};
try{
await set(ref(db,"siteContent/globalTimer"),data);
showMessage("Timer published live to connected ThoVid viewers.");
}catch(error){
console.error("Timer publish failed:",error);
showMessage("Could not publish the timer. Check Firebase connection and write rules.");
}
});
document.getElementById("admin-clear-timer")?.addEventListener("click",async()=>{
if(!isAdminUser())return;
try{
await remove(ref(db,"siteContent/globalTimer"));
document.getElementById("admin-timer-datetime").value="";
document.getElementById("admin-timer-message").value="";
showMessage("Timer cleared for all connected viewers.");
}catch(error){
console.error("Timer clear failed:",error);
showMessage("Could not clear the timer. Check Firebase write rules.");
}
});
document.getElementById("balloons-btn")?.addEventListener("click",async()=>{if(!isAdminUser())return;try{await set(ref(db,"siteContent/balloonEvent"),{id:Date.now()+"-"+Math.random().toString(36).slice(2),sentAt:Date.now()});showMessage("Balloons launched for connected viewers!");}catch(e){console.error("Balloon broadcast failed:",e);showMessage("Could not broadcast balloons. Check Firebase rules and connection.");}});
document.getElementById("snow-btn")?.addEventListener("click",async()=>{if(!isAdminUser())return;try{await set(ref(db,"siteContent/snowEvent"),{id:Date.now()+"-"+Math.random().toString(36).slice(2),sentAt:Date.now()});showMessage("Snow started for connected viewers!");}catch(e){console.error("Snow broadcast failed:",e);showMessage("Could not broadcast snow. Check Firebase rules and connection.");}});

$("moderation-btn").onclick=async()=>{
cleanupDashboard();
window.thovidClosePanels?.();
cleanupVideo();
cleanupChannel();

await refreshModerationState();

if(!isModerator){
return showMessage("You are not a moderator.")
}

$("auth").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("dashboard-view").style.display="none";

$("mod-view").style.display="block";
tvTop("mod-view");

await loadVideoReports();
await loadModerationTargets();
await loadTerminatedAccounts();

if(isAdmin){
await loadModeratorList()
}
};

$("back-moderation").onclick=async()=>{
$("mod-view").style.display="none";
$("user-area").style.display="flex";
$("app").style.display="block";

await checkChannel();
await loadProfileButton();
loadVideos()
};

async function checkChannel(){
const channels=await findMyChannels();

if(!channels.length){
currentChannelId=null;
$("channel-info").innerHTML='<button id="create-channel">Make a Channel</button>';
$("create-channel").onclick=createChannel;
await loadProfileButton();
return;
}

// A terminated channel blocks access and carries a scheduled account deletion.
for(const[id,c] of channels){
if(c?.terminated){
currentChannelId=null;
showBanPage("terminated",c.terminationReason||"Content moderation",c.terminatedAt);
return;
}
if(c?.banned&&banIsActive(c.ban)){
currentChannelId=null;
showBanPage("channel",c.ban.reason||"Content moderation");
return;
}
// Once a temporary ban expires, require a fresh acknowledgement for this ban.
if(c?.banned&&c.ban&&Number(c.ban.expiresAt)>0&&Number(c.ban.expiresAt)<=Date.now()){
const acceptedSnap=await get(ref(db,"users/"+currentUser.uid+"/channelBanTermsAccepted/"+id));
const expected=String(c.ban.createdAt||c.ban.expiresAt||"");
if(acceptedSnap.val()!==expected){
currentChannelId=null;
showChannelBanTermsNotice(id,c);
return;
}
}
}

const active=channels.filter(([id,c])=>c&&!c.terminated&&!(c.banned&&banIsActive(c.ban)));
if(!active.length){
currentChannelId=null;
$("channel-info").textContent="Your channel is unavailable.";
await loadProfileButton();
return;
}

const accountSnap=await get(ref(db,"users/"+currentUser.uid));
const savedChannelId=accountSnap.val()?.channelId||"";
let selected=active.find(([id])=>id===savedChannelId);
if(!selected)selected=active.find(([id,c])=>!c.parentChannelId)||active[0];
const[id,c]=selected;
currentChannelId=id;
await update(ref(db,"users/"+currentUser.uid),{
email:currentUser.email||"",
channelId:id,
channelName:c.name||""
});
const switchMainButton=$("thovid-switch-main-menu");
if(switchMainButton)switchMainButton.style.display=c.parentChannelId?"block":"none";
$("channel-info").textContent="Your channel: "+(c.name||"Unnamed")+(c.parentChannelId?" · Multi-Channel":"");
await loadProfileButton();
}

function createChannel(){
if(!currentUser){
return showMessage("You must be logged in.")
}

const b=document.createElement("div");
b.className="site-box";

const h=document.createElement("div");
h.className="site-box-title";
h.textContent="Create Channel";

const m=document.createElement("div");
m.className="site-box-message";
m.textContent="Choose a name for your channel.";

const input=document.createElement("input");
input.placeholder="Channel name";
input.maxLength=60;

const bs=document.createElement("div");
bs.className="site-box-buttons";

const cancel=document.createElement("button");
cancel.textContent="Cancel";
cancel.onclick=closeSiteBox;

const create=document.createElement("button");
create.textContent="Create";
create.className="site-box-primary";

create.onclick=async()=>{
const name=input.value.trim();

if(!name){
m.textContent="Enter a channel name.";
return
}
if(name.length>60){m.textContent="Channel names must be 60 characters or less.";return}

create.disabled=true;
cancel.disabled=true;

try{
if((await findMyChannels()).length){
closeSiteBox();
return showMessage("You already have a channel.")
}

const r=push(ref(db,"channels"));

await set(r,{
name,
ownerId:currentUser.uid,
ownerEmail:normalizeEmail(currentUser.email),
likes:0,
views:0,
profilePic:""
});

currentChannelId=r.key;

await update(ref(db,"users/"+currentUser.uid),{
email:currentUser.email||"",
channelId:r.key,
channelName:name
});

closeSiteBox();

$("channel-info").textContent=
"Your channel: "+name;

await loadProfileButton();

showMessage("Channel created successfully!")
}catch(e){
create.disabled=false;
cancel.disabled=false;
m.textContent="Could not create channel: "+e.message
}
};

bs.append(cancel,create);
b.append(h,m,input,bs);

$("site-box-container").innerHTML="";
$("site-box-container").appendChild(b);
$("site-box-container").style.display="flex";

setTimeout(()=>input.focus(),50);
}

function channelIsUnavailable(c){
return !c||
c.terminated||
(c.banned&&banIsActive(c.ban))
}

function getWatchedChannels(){
try{
return JSON.parse(
localStorage.getItem("thovid_watched_channels")||"{}"
)||{}
}catch{
return{}
}
}

function markWatchedChannel(id){
if(!id)return;

try{
const w=getWatchedChannels();
w[id]=Date.now();

localStorage.setItem(
"thovid_watched_channels",
JSON.stringify(w)
)
}catch{}
}

// This key records videos whose view was actually saved to Firebase.
// Keep it separate from recommendation history: merely opening a video
// must never make its first genuine view look like a repeat view.
const COUNTED_VIDEO_VIEWS_KEY="thovid_counted_video_views_v2";
function getViewedVideos(){
try{return JSON.parse(localStorage.getItem(COUNTED_VIDEO_VIEWS_KEY)||"{}")||{}}
catch{return{}}
}
function hasViewedVideo(id){return !!getViewedVideos()[id]}
function markVideoViewed(id){
if(!id)return;
try{
const viewed=getViewedVideos();
viewed[id]=true;
localStorage.setItem(COUNTED_VIDEO_VIEWS_KEY,JSON.stringify(viewed));
}catch{}
}
function getCompletedVideos(){
try{return JSON.parse(localStorage.getItem("thovid_completed_videos")||"{}")||{}}
catch{return{}}
}
function hasCompletedVideo(id){return !!getCompletedVideos()[id]}
function markVideoCompleted(id){
if(!id)return;
try{
const completed=getCompletedVideos();
completed[id]=true;
localStorage.setItem("thovid_completed_videos",JSON.stringify(completed));
}catch{}
}
async function addVideoView(key, video){
if(!key) return {counted:false};

// Update the video's Firebase Realtime Database counter directly.
// Use the backend only if Firebase denies this counter write.
const viewsRef = ref(db, "videos/" + key + "/views");
let result;
try{result=await runTransaction(viewsRef,current=>(Number(current)||0)+1,{applyLocally:false})}
catch(err){
if(!/permission.denied/i.test(String(err.code)+" "+err.message))throw err;
const saved=await tvRequest("/video-view",{id:key,visitId:crypto.randomUUID()});
if(!Number.isFinite(saved.views))throw err;
if(saved.counted===false)return {counted:false,views:saved.views};
result={committed:true,snapshot:{val:()=>saved.views}};
}

if (!result.committed) {
throw new Error("Firebase did not save the view count.");
}

if (video) video.views = Number(result.snapshot.val()) || 0;
if(tvCards?.[key])tvCards[key].views=Number(result.snapshot.val())||0;
return {counted:true, views:Number(result.snapshot.val()) || 0};
}

function getRecommendationHistory(){
try{
const value=JSON.parse(localStorage.getItem("thovid_recommendation_history")||"[]");
const days=Number(tvRead("expiry","0")),limit=days?Date.now()-days*86400000:0;
const kept=Array.isArray(value)?value.filter(v=>v?.watchedAt>=limit):[];
if(Array.isArray(value)&&value.length!==kept.length)localStorage.setItem("thovid_recommendation_history",JSON.stringify(kept));
return kept;
}catch{return[]}
}

function rememberVideoForRecommendations(video,id){
if(tvRead("paused",false))return;
if(!video||!id)return;
try{
const prev=getRecommendationHistory();const history=prev.filter(item=>item&&item.id!==id);
history.unshift({
seconds:prev.find(item=>item.id===id)?.seconds||0,
id:String(id),
channelId:String(video.channelId||""),
videoType:String(video.videoType||""),
title:String(video.title||""),
description:String(video.description||""),
watchedAt:Date.now()
});
localStorage.setItem("thovid_recommendation_history",JSON.stringify(history.slice(0,300)));
}catch{}
}

function videoPublishedTimestamp(video){
const raw=video?.publishedAt??video?.uploaded??0;
if(typeof raw==="number"||(/^\d+$/.test(String(raw||"")))){
const numeric=Number(raw);
if(!Number.isFinite(numeric)||numeric<=0)return 0;
return numeric<1000000000000?numeric*1000:numeric;
}
const parsed=Date.parse(String(raw||""));
return Number.isFinite(parsed)?parsed:0;
}

function recommendationWords(video){
const source=[
video?.title,video?.description,video?.videoType,
...(Array.isArray(video?.tags)?video.tags:[])
].join(" ").toLowerCase();
return new Set((source.match(/[a-z0-9]{3,}/g)||[]).filter(word=>
!["the","and","for","with","from","this","that","video","official","part"].includes(word)
));
}

function buildRecommendedVideoList(videos,channels,options={}){
const current=options.currentVideo||null;
const currentId=String(options.currentId||"");
const safeSearch=!!options.safeSearch;
const history=getRecommendationHistory();
const viewed=getViewedVideos();
let impressions={};
try{impressions=JSON.parse(localStorage.getItem("thovid_recommendation_impressions")||"{}")||{}}catch{}
const historyWords=new Set();
const categoryWeights=new Map();
const channelWeights=new Map();

history.slice(0,20).forEach((item,index)=>{
const weight=Math.max(1,20-index)*Math.min(2,0.15+(Number(item.seconds)||0)/60);
recommendationWords(item).forEach(word=>historyWords.add(word));
const type=String(item.videoType||"").trim().toLowerCase();
const channel=String(item.channelId||"");
if(type)categoryWeights.set(type,(categoryWeights.get(type)||0)+weight);
if(channel)channelWeights.set(channel,(channelWeights.get(channel)||0)+weight);
});

if(current){
recommendationWords(current).forEach(word=>historyWords.add(word));
const type=String(current.videoType||"").trim().toLowerCase();
const channel=String(current.channelId||"");
if(type)categoryWeights.set(type,(categoryWeights.get(type)||0)+24);
if(channel)channelWeights.set(channel,(channelWeights.get(channel)||0)+5);
}

const currentSource=current?String(current.driveFileId||current.videoUrl||"").trim():"";
const seenSources=new Set(currentSource?[currentSource]:[]);
const candidates=[];

Object.entries(videos||{}).forEach(([id,video])=>{
if(!id||!video||typeof video!=="object"||Array.isArray(video)||
tvBlocked(video.ownerId)||id===currentId||video.terminated||
(video.banned&&banIsActive(video.ban))||
(video.scheduledAt&&Number(video.scheduledAt)>Date.now())||
!(video.videoUrl||video.driveFileId||video.hasMedia)||
(safeSearch&&videoHasModerationWarning(video))||
(video.channelId&&channelIsUnavailable(channels?.[video.channelId])))return;

const source=String(video.driveFileId||video.videoUrl||id).trim();
if(!source||seenSources.has(source))return;
seenSources.add(source);

const words=recommendationWords(video);
let overlap=0;
words.forEach(word=>{if(historyWords.has(word))overlap++});
const type=String(video.videoType||"").trim().toLowerCase();
const channel=String(video.channelId||"");
const categoryScore=Math.min(36,(categoryWeights.get(type)||0)*1.8);
const channelScore=Math.min(12,(channelWeights.get(channel)||0)*0.65);
const freshnessDate=videoPublishedTimestamp(video);
const ageHours=freshnessDate?Math.max(0,(Date.now()-freshnessDate)/3600000):10000;
const freshness=Math.max(0,20-Math.log2(1+ageHours)*2.2);
const popularity=Math.min(20,
Math.log10(1+Math.max(0,Number(video.views||0)))*5+
Math.log10(1+Math.max(0,Number(video.likes||0)))*4
);
const novelty=viewed[id]?-42:18;
const repeatPenalty=Math.min(45,Math.max(0,Number(impressions[id]||0))*9);
const relevance=Math.min(30,overlap*4);
// A little session randomness prevents the exact same ordering on every refresh.
const exploration=Math.random()*16;
candidates.push({
id,video,
score:categoryScore+channelScore+relevance+freshness+popularity+novelty-repeatPenalty+exploration,
uploaded:freshnessDate,
wasViewed:!!viewed[id],
type:type||"other",
channel
});
});

const unseen=candidates.filter(item=>!item.wasViewed);
const pool=unseen.length>=Math.min(8,candidates.length)?unseen:candidates;
pool.sort((a,b)=>b.score-a.score||b.uploaded-a.uploaded);

// Greedy diversity: avoid repeating the same creator/category in consecutive cards.
const result=[];
const channelCounts=new Map();
const categoryCounts=new Map();
const remaining=pool.slice();
while(remaining.length&&result.length<48){
let bestIndex=-1,bestAdjusted=-Infinity;
for(let i=0;i<remaining.length;i++){
const item=remaining[i];
const channelCount=channelCounts.get(item.channel)||0;
const categoryCount=categoryCounts.get(item.type)||0;
const diversityPenalty=channelCount*22+categoryCount*5;
const adjusted=item.score-diversityPenalty;
if(adjusted>bestAdjusted){bestAdjusted=adjusted;bestIndex=i;}
}
const [chosen]=remaining.splice(bestIndex,1);
result.push(chosen);
if(chosen.channel)channelCounts.set(chosen.channel,(channelCounts.get(chosen.channel)||0)+1);
categoryCounts.set(chosen.type,(categoryCounts.get(chosen.type)||0)+1);
}
return result;
}

function createThoVidAdCard(video,videoId){
const card=createVideoElement(video,videoId);if(!card)return null;
card.dataset.recId=videoId;card.classList.add("thovid-home-ad-card");
const badge=document.createElement("span");
badge.className="thovid-home-ad-badge";
badge.textContent="AD";
badge.setAttribute("aria-label","Advertisement");
card.appendChild(badge);
return card;
}
function thoVidAdContentAvailable(ad,videos,channels){
const video=videos?.[ad?.videoId];
if(!video||video.terminated===true||video.banned===true||video.private||["private","unlisted"].includes(video.visibility)||video.scheduledAt>Date.now()||tvBlocked(video.ownerId))return false;
const channelId=String(ad?.channelId||video.channelId||"");
if(channelId){
const channel=channels?.[channelId];
if(!channel||channelIsUnavailable(channel))return false;
}
return true;
}
async function getThoVidActiveAds(videos,channels,terms=[]){
const snap=await get(ref(db,"siteContent/thovidAds"));
const entries=Object.entries(snap.val()||{}).filter(([,ad])=>{
if(!ad||ad.active!==true||Number(ad.expiresAt||0)<=Date.now())return false;
const v=videos[ad.videoId];if(!thoVidAdContentAvailable(ad,videos,channels))return false;
if(terms.length){const channel=channels[v.channelId]||{};const hay=[v.title,v.description,v.videoType,channel.name,channel.username].join(" ").toLocaleLowerCase();if(!terms.every(term=>hay.includes(term)))return false;}
return true;
});
const unique=[...new Map(entries.map(([id,ad])=>[String(ad.videoId),{adId:id,...ad}])).values()];
for(let i=unique.length-1;i>0;i--){const j=Math.floor(Math.random()*(i+1));[unique[i],unique[j]]=[unique[j],unique[i]];}
return unique.slice(0,6);
}

function tvListenCards(render,fail){
let stop=null,cancelled=false;
const full=()=>{if(!cancelled)stop=onValue(ref(db,"videos"),render,fail)};
get(ref(db,"videoSummaryConfig/refreshed")).then(snap=>{
if(cancelled)return;
if(!snap.val()||Date.now()-Number(snap.val())>300000)return full();
stop=onValue(ref(db,"videoSummaries"),render,full);
}).catch(full);
return ()=>{cancelled=true;stop?.()};
}
function loadVideos(){
if(["community","forums","whats-new","watch","channel","games"].includes(document.body.dataset.page)&&location.pathname!=="/")return;
cleanupVideos();
if(/^\/(channel=|video=|games(?:\/|$))/.test(location.pathname))return;
if(document.body.classList.contains("category-page-active"))return;
videosUnsubscribe=tvListenCards(

async snap=>{
const revision=++homeRevision;
const videos=snap.val()||{};
let channels={};
try{channels=(await tvChannels()).val()||{}}catch(error){
console.warn("Could not load channels for recommendations:",error);
}
const safeSearch=await isSafeSearchEnabled();
if(revision!==homeRevision)return;
const recommendations=buildRecommendedVideoList(videos,channels,{safeSearch});
tvPremiereList(videos,channels,safeSearch);tvCards=videos;tvCardsAt=Date.now();tvShelves(Object.entries(videos).filter(([id,v])=>v&&!v.banned&&!v.terminated&&!v.private&&v.visibility!=="private"&&v.visibility!=="unlisted"&&!(v.scheduledAt>Date.now())&&(v.hasMedia||v.driveFileId||v.videoUrl)&&!channelIsUnavailable(channels[v.channelId])&&!(safeSearch&&videoHasModerationWarning(v))).map(([id,video])=>({id,video})),channels).catch(e=>console.warn("Extra shelves unavailable",e.message));
const container=$("recommendations");
if(container){
const fragment=document.createDocumentFragment();
const promotedIds=new Set();
if(!currentUser||(premiumStatusKnown&&!isPremium)){
try{
const ads=await getThoVidActiveAds(videos,channels);
if(revision!==homeRevision)return;
ads.forEach(ad=>{
const video=videos[ad.videoId];if(!video||(safeSearch&&videoHasModerationWarning(video)))return;
const card=createThoVidAdCard(video,ad.videoId);
if(card){fragment.append(card);promotedIds.add(ad.videoId);}
});
}catch(adError){console.warn("ThoVid homepage ads could not be loaded:",adError);}
}
if(revision!==homeRevision)return;
const organic=recommendations.filter(({id})=>!promotedIds.has(id));
if(!organic.length&&!promotedIds.size){
container.innerHTML='<p class="empty">No videos available to recommend yet.</p>';
}else{
organic.slice(0,36).forEach(({id,video})=>{
const el=createVideoElement(video,id,channels);el.dataset.recId=id;fragment.append(el);
});
container.replaceChildren(fragment);
try{
const impressions=JSON.parse(localStorage.getItem("thovid_recommendation_impressions")||"{}")||{};
recommendations.slice(0,36).forEach(({id})=>{impressions[id]=Number(impressions[id]||0)+1;});
const entries=Object.entries(impressions).sort((a,b)=>Number(b[1])-Number(a[1])).slice(0,500);
localStorage.setItem("thovid_recommendation_impressions",JSON.stringify(Object.fromEntries(entries)));
}catch{}
}
}
loadPopularThisMonth(videos,channels,safeSearch);
loadPopularMusic(videos,channels,safeSearch);
},
error=>{
$("recommendations").innerHTML='<p class="empty">Could not load videos.</p>';
$("popular-month-videos").innerHTML='<p class="empty">Popular videos could not be loaded.</p>';
$("popular-music-videos").innerHTML='<p class="empty">Popular music could not be loaded.</p>';
console.error("ThoVid recommendations:",error);
}
);
}

function loadPopularThisMonth(videos,channels,safeSearch=false){
const container=document.getElementById("popular-month-videos");
if(!container)return;

// Clear the old list first so repeated Firebase updates never duplicate entries.
container.replaceChildren();

try{
const now=new Date();
const monthStart=new Date(now.getFullYear(),now.getMonth(),1).getTime();
const nextMonth=new Date(now.getFullYear(),now.getMonth()+1,1).getTime();
const videoEntries=videos&&typeof videos==="object"&&!Array.isArray(videos)
?Object.entries(videos):[];
const channelData=channels&&typeof channels==="object"?channels:{};

const rows=videoEntries.filter(([id,v])=>{
if(!id||!v||typeof v!=="object"||Array.isArray(v))return false;

try{
const published=Number(videoPublishedTimestamp(v));
if(!Number.isFinite(published)||published<monthStart||published>=nextMonth)return false;
if(v.terminated)return false;
if(safeSearch&&videoHasModerationWarning(v))return false;
if(v.banned&&banIsActive(v.ban))return false;

const scheduledAt=Number(v.scheduledAt||0);
if(scheduledAt>0&&scheduledAt>Date.now())return false;
if(channelIsUnavailable(channelData[v.channelId]))return false;

return true;
}catch(videoError){
console.warn("Skipping invalid video in Popular This Month:",id,videoError);
return false;
}
}).sort((a,b)=>{
const score=v=>{
const views=Number(v?.views)||0;
const likes=Number(v?.likes)||0;
return views+likes*3;
};
return score(b[1])-score(a[1]);
}).slice(0,6);

if(!rows.length){
container.innerHTML='<p class="empty">No videos published this month yet.</p>';
return;
}

rows.forEach(([id,v])=>{
try{
const element=createVideoElement(v,id,channels);
if(element)container.appendChild(element);
}catch(renderError){
console.warn("Could not display a Popular This Month video:",id,renderError);
}
});

if(!container.children.length){
container.innerHTML='<p class="empty">Popular videos could not be displayed.</p>';
}
}catch(error){
console.error("Popular This Month error:",error);
container.innerHTML='<p class="empty">Popular videos could not be loaded. Please try again later.</p>';
}
}

function musicScore(v){
return (Number(v.views)||0)+3*(Number(v.likes)||0);
}

// Both Explore and direct category links use the same filtered list.
function renderCategoryCards(host,category,rows,channels){
const fragment=document.createDocumentFragment();
const addCard=([id,video])=>fragment.append(createVideoElement(video,id,channels));
if(category.toLowerCase()==="music"&&rows.length){
const heading=document.createElement("h2");
heading.className="music-divider";
heading.textContent="Popular Music";
fragment.append(heading);
const top=[...rows].sort((a,b)=>musicScore(b[1])-musicScore(a[1])).slice(0,4);
top.forEach(addCard);
const selected=new Set(top.map(([id])=>id));
rows=rows.filter(([id])=>!selected.has(id));
if(rows.length){
const latest=heading.cloneNode(false);
latest.textContent="Latest Music";
fragment.append(latest);
}
}
rows.forEach(addCard);
host.replaceChildren(fragment);
}
function loadPopularMusic(videos,channels,safeSearch=false){
const container=document.getElementById("popular-music-videos");
if(!container)return;
container.replaceChildren();
try{
const channelData=channels&&typeof channels==="object"?channels:{};
const entries=videos&&typeof videos==="object"&&!Array.isArray(videos)?Object.entries(videos):[];
const rows=entries.filter(([id,v])=>{
if(!id||!v||typeof v!=="object"||Array.isArray(v))return false;
try{
const category=String(v.videoType||v.category||"").trim().toLowerCase();
if(category!=="music")return false;
if(v.terminated)return false;
if(safeSearch&&videoHasModerationWarning(v))return false;
if(v.banned&&banIsActive(v.ban))return false;
const scheduledAt=Number(v.scheduledAt||0);
if(scheduledAt>0&&scheduledAt>Date.now())return false;
if(channelIsUnavailable(channelData[v.channelId]))return false;
return true;
}catch(error){console.warn("Skipping invalid Popular Music video:",id,error);return false;}
}).sort((a,b)=>{
return musicScore(b[1])-musicScore(a[1]);
}).slice(0,8);
if(!rows.length){container.innerHTML='<p class="empty">No music videos available yet.</p>';return;}
rows.forEach(([id,v])=>{
try{const element=createVideoElement(v,id,channels);if(element)container.appendChild(element);}
catch(error){console.warn("Could not display Popular Music video:",id,error);}
});
if(!container.children.length)container.innerHTML='<p class="empty">Popular music could not be displayed.</p>';
}catch(error){console.error("Popular Music error:",error);container.innerHTML='<p class="empty">Popular music could not be loaded.</p>';}
}

document.getElementById("popular-music-prev")?.addEventListener("click",()=>{const track=document.getElementById("popular-music-videos");if(track)track.scrollBy({left:-track.clientWidth,behavior:"smooth"});});
document.getElementById("popular-music-next")?.addEventListener("click",()=>{const track=document.getElementById("popular-music-videos");if(track)track.scrollBy({left:track.clientWidth,behavior:"smooth"});});
document.getElementById("popular-music-play-all")?.addEventListener("click",()=>{const first=document.querySelector("#popular-music-videos .video");if(first)first.click();else showMessage("There are no music videos to play yet.");});

function thovidRelativeTime(timestamp){
const t=Number(timestamp)||Date.parse(timestamp)||0;
if(!t)return "just now";
const seconds=Math.max(0,Math.floor((Date.now()-t)/1000));
if(seconds<60)return seconds<=5?"just now":seconds+" seconds ago";
const minutes=Math.floor(seconds/60);if(minutes<60)return minutes+" minute"+(minutes===1?"":"s")+" ago";
const hours=Math.floor(minutes/60);if(hours<24)return hours+" hour"+(hours===1?"":"s")+" ago";
const days=Math.floor(hours/24);if(days<30)return days+" day"+(days===1?"":"s")+" ago";
const months=Math.floor(days/30);if(months<12)return months+" month"+(months===1?"":"s")+" ago";
const years=Math.floor(days/365);return years+" year"+(years===1?"":"s")+" ago";
}
/* ThoVid player keyboard shortcuts: reliable Space handling without stealing form/button input. */
(function(){
"use strict";
if(window.__thovidPlayerKeyboardV2)return;
window.__thovidPlayerKeyboardV2=true;
document.addEventListener("keydown",event=>{
const player=document.getElementById("video-player"),page=document.getElementById("video-view");
if(!player||!player.isConnected||!page||getComputedStyle(page).display==="none"||!player.getClientRects().length)return;
const target=event.target;
if(target&&(target.isContentEditable||/^(INPUT|TEXTAREA|SELECT|BUTTON)$/.test(target.tagName)))return;
if(event.altKey||event.ctrlKey||event.metaKey)return;
const key=String(event.key||"").toLowerCase();
const isSpace=event.code==="Space"||key===" ";
if(isSpace||key==="k"){
if(event.repeat)return;
event.preventDefault();
if(player.paused){
try{const result=player.play();if(result&&typeof result.catch==="function")result.catch(error=>console.warn("ThoVid playback shortcut:",error))}
catch(error){console.warn("ThoVid playback shortcut:",error)}
}else player.pause();
return;
}
if(key==="f"){
event.preventDefault();
if(document.fullscreenElement){if(document.exitFullscreen)document.exitFullscreen().catch(()=>{});return}
const fullscreenTarget=player.closest(".thovid-ad-player-wrap")||player.parentElement||player;
const request=fullscreenTarget.requestFullscreen||fullscreenTarget.webkitRequestFullscreen;
if(request){try{const result=request.call(fullscreenTarget);if(result&&result.catch)result.catch(()=>{})}catch(e){console.warn("ThoVid fullscreen shortcut:",e)}}
}else if(key==="arrowleft"||key==="arrowright"){
event.preventDefault();if(Number.isFinite(player.duration))player.currentTime=Math.max(0,Math.min(player.duration,player.currentTime+(key==="arrowleft"?-5:5)));
}else if(key==="arrowup"||key==="arrowdown"){
event.preventDefault();player.volume=Math.max(0,Math.min(1,player.volume+(key==="arrowup"?.05:-.05)));
}else if(key==="m"){event.preventDefault();player.muted=!player.muted}
},true);
})();
function getVideoCollaboratorIds(video){
const ids=new Set(Array.isArray(video?.collaboratorChannelIds)?video.collaboratorChannelIds:[]);
Object.entries(video?.collaborationInvites||{}).forEach(([id,invite])=>{
if(invite?.status==="accepted")ids.add(id);
});
return [...ids].filter(id=>id&&id!==video?.channelId);
}

function tvChannelUpload(v,key,channels,channelId){
const card=createVideoElement(v,key,channels);
const image=card.querySelector(".thumbnail"),info=card.querySelector(".video-info");
const title=info.querySelector(".video-title"),meta=info.querySelector(".video-meta");
const links=[...meta.querySelectorAll(".channel-link")];
const frame=tvNode("div");
frame.className="channel-preview";
image.before(frame);frame.append(image);
const duration=Math.floor(Number(v.durationSeconds??v.duration));
if(Number.isFinite(duration)&&duration>0){
const hours=Math.floor(duration/3600),minutes=Math.floor(duration/60)%60;
const stamp=tvNode("span",(hours?hours+":"+String(minutes).padStart(2,"0"):minutes)+":"+String(duration%60).padStart(2,"0"));
stamp.className="channel-length";frame.append(stamp);
}
const views=Number(v.views)||0,when=v.endedAt||v.publishedAt||v.uploaded;
const details=[views.toLocaleString()+(views===1?" view":" views")];
if(v.scheduledAt>Date.now())details.unshift("Scheduled");
else if(when)details.push((v.liveStream?"Streamed ":"")+thovidRelativeTime(when));
if(v.madeForKids)details.push("Made for kids");
const likes=Math.max(0,Number(v.likes)||0),dislikes=Math.max(0,Number(v.dislikes)||0);

meta.textContent=details.join(" · ");
const votes=tvNode("div","Likes "+likes.toLocaleString()+" · Dislikes "+dislikes.toLocaleString());
votes.className="tv-channel-votes";
info.style.cssText="display:grid!important;grid-template-columns:minmax(0,1fr);gap:3px;height:auto!important;max-height:none!important;overflow:visible!important";
votes.style.cssText="display:block!important;font-size:12px;line-height:1.4;white-space:normal;overflow-wrap:anywhere";
title.title=title.textContent;
info.replaceChildren(title);
if(links.length){
const contributors=tvNode("div");contributors.className="channel-credits";
for(const link of links){link.style.cssText="display:inline-block!important;min-width:0;white-space:normal;overflow-wrap:anywhere;text-decoration:underline";contributors.append(link)}
info.append(contributors);
}
info.append(meta,votes);
return card;
}

function createVideoElement(v,key,channels){
const div=document.createElement("div");
div.className="video";

const img=document.createElement("img");
img.className="thumbnail";
img.alt=v.title||"Video thumbnail";
img.loading="lazy";
img.decoding="async";
div.append(img);
loadThumbnailWithServerFallback(img,v);

const info=document.createElement("div");
info.className="video-info";

const title=document.createElement("h3");
title.className="video-title";
title.textContent=v.title||"Untitled";

const meta=document.createElement("div");
meta.className="video-meta";

meta.innerHTML=

(v.scheduledAt&&Number(v.scheduledAt)>Date.now()?'<span>Scheduled</span>':"")+
"<span>Views "+
Number(v.views||0)+
"</span><span>Likes "+
Number(v.likes||0)+
"</span><span>Dislikes "+
Number(v.dislikes||0)+
"</span>";


if(v.madeForKids){
const kidsInfo=document.createElement("div");
kidsInfo.className="video-uploaded-date";
kidsInfo.textContent="This video is made for kids.";
info.appendChild(kidsInfo);
}

const uploadedDate=document.createElement("div");
uploadedDate.className="video-uploaded-date";
uploadedDate.textContent=v.liveStream
? "Live streamed "+thovidRelativeTime(v.endedAt||v.publishedAt||v.uploaded||Date.now())
: formatUploadedDate(v.uploaded);

const channel=document.createElement(v.channelId?"a":"span");
channel.className="channel-link";
if(v.channelId)channel.href="/channel="+encodeURIComponent(v.channelId);
channel.textContent=String(channels?.[v.channelId]?.name||v.channelName||"Channel");
if(v.channelId&&!channels?.[v.channelId]){void get(ref(db,"channels/"+v.channelId+"/name")).then(snap=>{if(snap.exists()&&channel.isConnected)channel.textContent=String(snap.val()||v.channelName||"Channel")}).catch(()=>{});}

channel.onclick=e=>{
e.stopPropagation();
if(v.channelId&&(e.ctrlKey||e.metaKey||e.shiftKey||e.altKey||e.button!==0))return;
e.preventDefault();
stopVideoPlayback();

if(v.channelId){
openChannel(v.channelId)
}else{
showMessage("This video has no channel.")
}
};


meta.appendChild(channel);
getVideoCollaboratorIds(v).forEach(collaboratorId=>{
if(!collaboratorId||collaboratorId===v.channelId)return;
const collaboratorLink=document.createElement("a");
collaboratorLink.className="channel-link";
collaboratorLink.href="/channel="+encodeURIComponent(collaboratorId);
collaboratorLink.textContent=channels?.[collaboratorId]?.name||"Collaborator";
collaboratorLink.style.marginLeft="7px";
collaboratorLink.onclick=e=>{e.stopPropagation();if(e.ctrlKey||e.metaKey||e.shiftKey||e.altKey||e.button!==0)return;e.preventDefault();stopVideoPlayback();openChannel(collaboratorId)};
if(!channels?.[collaboratorId])void get(ref(db,"channels/"+collaboratorId+"/name")).then(snap=>{if(snap.exists()&&collaboratorLink.isConnected)collaboratorLink.textContent=String(snap.val()||"Collaborator")}).catch(()=>{});
meta.appendChild(collaboratorLink);
});
info.append(title,meta,uploadedDate);
div.append(info);

if(currentUser&&v.ownerId===currentUser.uid){
const edit=document.createElement("button");
edit.className="edit-btn";
edit.textContent="Edit";

edit.onclick=e=>{
e.stopPropagation();
openEditModal(v,key,title,img)
};

div.appendChild(edit)
}

div.onclick=()=>openVideo(v,key);

return div
}

function openUploadVideoDialog(initialFormat="auto"){

function addRandomThumbnailButton(thumb, file) {
const button = document.createElement("button");
button.type = "button";
button.textContent = "Select random image from the video";
button.style.display = "block";
button.style.margin = "8px 0";

const status = document.createElement("div");
status.style.fontSize = "13px";
status.style.margin = "5px 0";

const preview = document.createElement("img");
preview.alt = "Thumbnail preview";
preview.style.display = "none";
preview.style.width = "160px";
preview.style.height = "90px";
preview.style.objectFit = "cover";

button.onclick = async () => {
const f = file.files?.[0];

if (!f) {
status.textContent = "Choose a video first.";
return;
}

button.disabled = true;
status.textContent = "Creating thumbnail...";

const video = document.createElement("video");
const url = URL.createObjectURL(f);

video.muted = true;
video.preload = "auto";
video.playsInline = true;

try {
await new Promise((resolve, reject) => {
video.onloadedmetadata = resolve;
video.onerror = () => reject(new Error("Could not read the video."));
video.src = url;
});

const duration = video.duration;

if (!Number.isFinite(duration) || duration <= 0) {
throw new Error("Invalid video duration.");
}

const time = duration > 2
? 1 + Math.random() * (duration - 2)
: duration / 2;

await new Promise((resolve, reject) => {
video.onseeked = resolve;
video.onerror = () => reject(new Error("Could not capture a frame."));
video.currentTime = time;
});

const scale = Math.min(
1,
1280 / video.videoWidth,
720 / video.videoHeight
);

const canvas = document.createElement("canvas");
canvas.width = Math.max(1, Math.round(video.videoWidth * scale));
canvas.height = Math.max(1, Math.round(video.videoHeight * scale));

const ctx = canvas.getContext("2d");
if (!ctx) throw new Error("Could not create the thumbnail.");

ctx.drawImage(video, 0, 0, canvas.width, canvas.height);

const blob = await new Promise(resolve =>
canvas.toBlob(resolve, "image/jpeg", 0.85)
);

if (!blob) throw new Error("Could not save the thumbnail.");

const generated = new File(
[blob],
"thovid-thumbnail.jpg",
{ type: "image/jpeg" }
);

const transfer = new DataTransfer();
transfer.items.add(generated);
thumb.files = transfer.files;

preview.src = URL.createObjectURL(blob);
preview.style.display = "block";

status.textContent =
"Thumbnail selected at " +
Math.floor(time / 60) + ":" +
String(Math.floor(time % 60)).padStart(2, "0") + ".";

} catch (e) {
console.error("Thumbnail generation:", e);
status.textContent = e.message || "Could not create thumbnail.";
} finally {
video.pause();
video.removeAttribute("src");
video.load();
URL.revokeObjectURL(url);
button.disabled = false;
}
};


button.onclick = async () => {
const f = file.files?.[0];

if (!f) {
status.textContent = "Choose a video first.";
return;
}

status.textContent = "Generating thumbnail...";
button.disabled = true;

let url = null;

try {
const video = document.createElement("video");
video.muted = true;
video.preload = "auto";
video.playsInline = true;

url = URL.createObjectURL(f);
video.src = url;

await new Promise((resolve, reject) => {
video.onloadedmetadata = resolve;
video.onerror = () => reject(
new Error("Could not read the video.")
);
});

const duration = video.duration;

if (!Number.isFinite(duration) || duration <= 0) {
throw new Error("The video duration is invalid.");
}

const time = duration > 1
? 0.5 + Math.random() * (duration - 0.5)
: 0;

await new Promise((resolve, reject) => {
video.onseeked = resolve;
video.onerror = () => reject(
new Error("Could not capture a video frame.")
);

video.currentTime = Math.min(time, duration - 0.01);
});

await new Promise(resolve =>
requestAnimationFrame(() =>
requestAnimationFrame(resolve)
)
);

if (!video.videoWidth || !video.videoHeight) {
throw new Error("The video frame is not ready.");
}

const canvas = document.createElement("canvas");
canvas.width = video.videoWidth;
canvas.height = video.videoHeight;

const ctx = canvas.getContext("2d");

if (!ctx) {
throw new Error("Could not create the thumbnail.");
}

ctx.drawImage(video, 0, 0, canvas.width, canvas.height);

const blob = await new Promise(resolve =>
canvas.toBlob(resolve, "image/jpeg", 0.9)
);

if (!blob) {
throw new Error("Could not create the thumbnail image.");
}

const generated = new File(
[blob],
"thovid-thumbnail.jpg",
{ type: "image/jpeg" }
);

const transfer = new DataTransfer();
transfer.items.add(generated);
thumb.files = transfer.files;

if (preview.src) {
URL.revokeObjectURL(preview.src);
}

preview.src = URL.createObjectURL(generated);
preview.style.display = "block";

status.textContent =
"Thumbnail generated successfully.";

} catch (error) {
status.textContent =
error.message || "Thumbnail generation failed.";
} finally {
if (url) URL.revokeObjectURL(url);
button.disabled = false;
}
};
return { button, status, preview };
}

if(!currentUser){
return showMessage("You must be logged in.")
}

if(!currentChannelId){
return showMessage("Create a channel first.")
}

const b=document.createElement("div");
b.className="site-box upload-video-box";

const h=document.createElement("div");
h.className="site-box-title";
const format=tvNode("select"),formatLabel=tvNode("label","Upload as ");
format.id="tv-upload-format";formatLabel.htmlFor=format.id;
format.append(new Option("Automatic","auto"),new Option("Video","video"),new Option("ThoVid Short","short"));
format.value=["video","short"].includes(initialFormat)?initialFormat:"auto";
h.textContent=format.value==="short"?"Upload ThoVid Short":"Upload Video";

const title = document.createElement("input");
title.placeholder = "Title";



const thumbLabel = document.createElement("span");
thumbLabel.textContent = "(Thumbnail) ";

const thumb = document.createElement("input");
thumb.type = "file";
thumb.accept = "image/*";

const fileLabel2 = document.createElement("span");
fileLabel2.textContent = "(Video) ";

const file = document.createElement("input");
file.type = "file";
file.accept = "video/*";

const thumbnailControls = addRandomThumbnailButton(thumb, file);

const fileLabel=document.createElement("div");
fileLabel.style.fontSize="13px";
fileLabel.style.color="#555";
fileLabel.textContent="Choose a video file (maximum 1GB)";

const desc=document.createElement("textarea");
desc.placeholder="Description · Add chapters on separate lines, e.g. 0:00 Intro and 0:30 Highlights";

const accessLabel=document.createElement("label");
accessLabel.textContent="Who can watch this video?";
accessLabel.style.display="block";
accessLabel.style.margin="10px 0 4px";
const videoAccess=document.createElement("select");
videoAccess.style.display="block";
videoAccess.style.width="100%";
videoAccess.innerHTML='<option value="everyone">Everyone</option><option value="premium">Premium users only</option>';



const accessHelp=document.createElement("small");
accessHelp.textContent="Premium-only videos remain visible to everyone, but only active Premium members can play them.";
accessHelp.style.display="block";
accessHelp.style.color="#666";
accessHelp.style.marginBottom="8px";

const playlistLabel=document.createElement("strong");
playlistLabel.textContent="Playlist (optional)";
playlistLabel.style.display="block";
playlistLabel.style.margin="10px 0 3px";
const playlistHelp=document.createElement("div");
playlistHelp.className="playlist-meta";
playlistHelp.textContent="Choose one or more playlists for this video.";

const collaborationLabel=document.createElement("strong");
collaborationLabel.textContent="Collaborate with a channel (optional)";
collaborationLabel.style.display="block";
collaborationLabel.style.margin="10px 0 3px";
const collaborationSearch=document.createElement("input");
collaborationSearch.type="search";
collaborationSearch.placeholder="Search for a channel...";
collaborationSearch.setAttribute("list","upload-collaboration-channel-options");
collaborationSearch.style.display="block";
collaborationSearch.style.width="100%";
const collaborationOptions=document.createElement("datalist");
collaborationOptions.id="upload-collaboration-channel-options";
const collaborationHelp=document.createElement("small");
collaborationHelp.textContent="Type a channel name and choose a match. The other channel must accept the invitation in Notifications.";
collaborationHelp.style.display="block";
collaborationHelp.style.color="#666";
collaborationHelp.style.marginBottom="8px";
let selectedCollaboratorId="";
const collaborationNameToIds=new Map();
collaborationSearch.addEventListener("input",()=>{
const typed=collaborationSearch.value.trim().toLocaleLowerCase();
const matches=collaborationNameToIds.get(typed)||[];
selectedCollaboratorId=matches.length===1?matches[0]:"";
if(!typed){collaborationHelp.textContent="Optional. Search for a channel to invite it to collaborate.";}
else if(matches.length===1){collaborationHelp.textContent="Selected: "+collaborationSearch.value+". They must accept the invitation.";}
else if(matches.length>1){collaborationHelp.textContent="More than one channel has that name. Search using a more specific name.";}
else{collaborationHelp.textContent="Choose a channel from the suggestions to select it.";}
});
void (async()=>{try{
const snap=await get(ref(db,"channels"));const channels=snap.val()||{};
Object.entries(channels).forEach(([id,c])=>{
if(!id||!c||id===currentChannelId||c.ownerId===currentUser?.uid||channelIsUnavailable(c))return;
const name=String(c.name||"Unnamed Channel").slice(0,60);
const key=name.trim().toLocaleLowerCase();
const ids=collaborationNameToIds.get(key)||[];ids.push(id);collaborationNameToIds.set(key,ids);
const option=document.createElement("option");option.value=name;collaborationOptions.appendChild(option);
});
}catch(e){console.warn("Could not load collaboration channels:",e);collaborationHelp.textContent="Could not load channels. You can publish without a collaborator.";}})();
const uploadSeries=seriesPicker(currentChannelId);
const uploadPlaylistChoices=document.createElement("div");
uploadPlaylistChoices.id="upload-playlist-choices";
uploadPlaylistChoices.style.border="1px solid #ddd";
uploadPlaylistChoices.style.padding="7px";
uploadPlaylistChoices.style.maxHeight="130px";
uploadPlaylistChoices.style.overflowY="auto";
uploadPlaylistChoices.textContent="Loading channel playlists...";

const typeLabel=document.createElement("label");
typeLabel.textContent="Video type (optional)";
const videoType=document.createElement("select");
videoType.innerHTML='<option value="">None</option><option>Horror</option><option>Gaming</option><option>Education</option><option>Entertainment</option><option>Music</option><option>Sports</option><option>News</option><option>Science</option><option>Documentary</option><option>Technology</option><option>Comedy</option><option>Animation</option><option>Vlogs</option><option>Tutorials</option><option value="Other">Other</option>';

const kidsLabel=document.createElement("label");
kidsLabel.style.display="block";
kidsLabel.style.margin="8px 0";
const madeForKids=document.createElement("input");
madeForKids.type="checkbox";
kidsLabel.append(madeForKids,document.createTextNode(" Made for kids"));

const previewTitle=document.createElement("strong");
previewTitle.textContent="Preview before publishing";
const previewVideo=document.createElement("video");
previewVideo.controls=true;
previewVideo.playsInline=true;
previewVideo.style.cssText="display:none;width:100%;max-height:220px;background:#000;margin:6px 0";
file.addEventListener("change",()=>{
const selected=file.files?.[0];
if(previewVideo.dataset.objectUrl)URL.revokeObjectURL(previewVideo.dataset.objectUrl);
if(selected){
const objectUrl=URL.createObjectURL(selected);
previewVideo.dataset.objectUrl=objectUrl;
previewVideo.src=objectUrl;
previewVideo.style.display="block";
}else{
previewVideo.removeAttribute("src");
previewVideo.style.display="none";
}
});

const scheduleLabel=document.createElement("span");
scheduleLabel.textContent="(Schedule) ";

const schedule=document.createElement("input");
schedule.type="datetime-local";
const premiere=tvNode("input"),premiereOption=tvNode("label"),vertical=tvNode("p");
premiere.type="checkbox";premiere.id="tv-premiere";
premiereOption.append(premiere," Premiere with countdown and chat at the scheduled time");
premiereOption.style.display="block";
vertical.setAttribute("role","status");
function explainFormat(){
const ready=previewVideo.readyState>=1;
const eligible=ready&&tvPortrait(previewVideo);
const short=format.value==="short"||(format.value==="auto"&&eligible);
h.textContent=short?"Upload ThoVid Short":"Upload Video";
vertical.textContent=format.value==="video"?"Standard video":!ready?"Shorts must be portrait videos of 60 seconds or less.":eligible?"ThoVid Short · portrait · up to 60 seconds":format.value==="short"?"Choose a portrait clip up to 60 seconds or switch to Video.":"Standard video · Shorts require portrait video up to 60 seconds.";
}
for(const e of ["loadedmetadata","durationchange","emptied","error"])previewVideo.addEventListener(e,explainFormat);
format.onchange=explainFormat;explainFormat();

const progress=document.createElement("div");
progress.className="upload-progress";

const progressBar=document.createElement("div");
progressBar.className="upload-progress-bar";
progressBar.style.width="0%";

progress.appendChild(progressBar);

const progressText=document.createElement("div");
progressText.className="upload-progress-text";
progressText.textContent="";

const bs=document.createElement("div");
bs.className="site-box-buttons";

const cancel=document.createElement("button");
cancel.textContent="Cancel";
cancel.onclick=closeSiteBox;

const upload=document.createElement("button");
upload.textContent="Publish Video";
upload.className="site-box-primary";

file.onchange=()=>{
if(file.files?.[0]){
const f=file.files[0];

fileLabel.textContent=
f.name+
" — "+
(f.size/1024/1024/1024).toFixed(2)+
" GB"
}
};

upload.onclick=async()=>{
if(premiere.checked&&!schedule.value)return showMessage("Choose a future premiere time.");
if(schedule.value&&!(new Date(schedule.value).getTime()>Date.now()))return showMessage("Choose a future time.");
const now=Date.now();

if(now-lastUploadTime<60000){
return showMessage(
"Please wait "+
Math.ceil((60000-(now-lastUploadTime))/1000)+
" seconds."
)
}

const t=title.value.trim();
let thumbnailFile=thumb.files?.[0];
const d=desc.value.trim();
const f=file.files?.[0];

if(!t||!thumbnailFile||!f){
return showMessage(
"Fill in Title, choose a thumbnail and choose a video file."
)
}

if(!thumbnailFile.type.startsWith("image/")){
return showMessage(
"Please choose an image file for the thumbnail."
)
}

if(!f.type.startsWith("video/")){
return showMessage("Please choose a video file.")
}

if(f.size>1024*1024*1024){
return showMessage(
"The video is too large. Maximum size is 1 GB."
)
}

const requested=format.value;
if(requested==="short"&&!tvPortrait(previewVideo)){
vertical.textContent="Shorts need a portrait video of 60 seconds or less. Wait for the preview or choose Video.";
vertical.scrollIntoView({block:"center"});return;
}
const previewDuration=Number.isFinite(previewVideo.duration)?previewVideo.duration:0;
format.disabled=file.disabled=true;
upload.disabled=true;
cancel.disabled=true;

progress.style.display="block";
progressBar.style.width="0%";
progressText.textContent="Starting upload...";

try{

const form=new FormData();


form.append(
"video",
f,
f.name
);

form.append(
"name",
f.name
);

if(thumbnailFile&&thumbnailFile.type!=="image/gif"){
try{
const jpeg=await (await fetch(await tvImage(thumbnailFile,960))).blob();
if(jpeg.size<thumbnailFile.size)thumbnailFile=new File([jpeg],"thumbnail.jpg",{type:jpeg.type});
}catch{}
}
form.append(
"thumbnail",
thumbnailFile,
thumbnailFile.name
);

form.append(
"thumbnailName",
thumbnailFile.name
);

progressText.textContent="Checking for duplicate videos…"
const fileSignature=await tvDigest(f)
const previous=tvRead("published-"+fileSignature,null)
if(previous){
 const existing=(await get(ref(db,"videos/"+previous))).val()
 if(existing?.ownerId===currentUser.uid&&existing.fileSignature===fileSignature)throw Error("This video is already uploaded as "+existing.title+". Edit it in Studio.")
}
const duplicate=await Promise.race([tvStudio("duplicate",{id:currentChannelId,signature:fileSignature}).catch(()=>null),thovidSleep(7000).then(()=>null)])
if(duplicate?.duplicate)throw Error("This video is already in your Studio.")
if(schedule.value&&new Date(schedule.value).getTime()<=Date.now())throw Error("Choose a later release time.");
const resumeKey="parts-"+fileSignature
const lastUpload=tvRead(resumeKey,null)
const uploadId = lastUpload?.id || ((window.crypto && typeof window.crypto.randomUUID === "function")
? window.crypto.randomUUID()
: (Date.now().toString(36) + "-" + Math.random().toString(36).slice(2) + "-" + Math.random().toString(36).slice(2)));
form.append("uploadId", uploadId);
form.tvResume=resumeKey;

const result = await uploadToAvailableServer(
form,
(percent, server, stage, queuePosition) => {
const p = Math.min(100, Math.round(percent));
const host = server ? new URL(server).hostname : "upload server";

progressBar.style.width = p + "%";

if (stage === "connecting") {
progressText.textContent = "Finding a free upload server (a sleeping server can take up to a minute to wake up)...";
} else if (stage === "busy") {
progressText.textContent = "All upload servers are busy right now. Your video has not been sent yet; waiting for a free spot...";
} else if (stage === "queued") {
progressText.textContent = "Video received by " + host + ". Waiting in its processing queue (position " + Math.max(1, Number(queuePosition) || 1) + "). You can keep this page open; it will start automatically.";
} else if (stage === "converting") {
progressText.textContent=Number.isFinite(queuePosition)?"Converting to MP4 · "+queuePosition+"%":"Video received. Preparing it for playback on "+host+"...";
} else if (stage === "saving") {
progressText.textContent = "Saving your video to Google Drive...";
} else if (stage === "processing" || (p >= 100 && stage !== "complete")) {
progressText.textContent = "Video received. Preparing and saving on " + host + "...";
} else if (stage === "checking") {
progressText.textContent = "Connection hiccup. Checking with " + host + " (your video is not sent again)...";
} else if (stage === "complete") {
progressText.textContent = "Video saved successfully.";
} else {
progressText.textContent = "Uploading... " + p + "%";
}

console.log("ThoVid upload progress:", {
percent: p,
stage: stage || "sending",
server: server
});
}
);

const data = result.data;

const selectedUploadServer = result.server;


progressBar.style.width="100%";

progressText.textContent=
"Saving video information...";

const r=
push(ref(db,"videos"));

const driveFileId=
data.fileId||"";

const driveUrl=
data.driveUrl||"";

const previewUrl=
data.previewUrl||"";

const thumbnailFileId=
data.thumbnailFileId||"";

const thumbnailUrl=
data.thumbnailPreviewUrl||"";

console.log("THUMBNAIL DEBUG",{
fileId:driveFileId,
thumbnailFileId:thumbnailFileId,
thumbnailUrl:thumbnailUrl,
uploadServer:selectedUploadServer,
response:data
});

const serverBase=
selectedUploadServer.replace(/\/$/,"");

const playableUrl=
driveFileId
?serverBase+
"/stream/"+
encodeURIComponent(
driveFileId
)
:(data.downloadUrl||"");

let scheduledAt=null;

if(schedule.value){
const scheduledTime=
new Date(schedule.value).getTime();


if (!Number.isFinite(scheduledTime)) {
throw new Error("Invalid scheduled date.");
}

if (scheduledTime <= Date.now()) {
throw new Error("Scheduled time must be in the future.");
}


scheduledAt=scheduledTime;
}

const mediaDimensions=await new Promise(resolve=>{
const serverDimensions={width:Number(data.videoWidth)||previewVideo.videoWidth||0,height:Number(data.videoHeight)||previewVideo.videoHeight||0,duration:Math.max(Number(data.durationSeconds)||0,previewDuration)};
let finished=false,objectUrl="";
const probe=document.createElement("video");
const finish=dimensions=>{
if(finished)return;
finished=true;
clearTimeout(timer);
probe.onloadedmetadata=null;
probe.onerror=null;
probe.removeAttribute("src");
try{probe.load();}catch{}
if(objectUrl)URL.revokeObjectURL(objectUrl);
resolve(dimensions);
};
const timer=setTimeout(()=>finish(serverDimensions),5000);
try{
objectUrl=URL.createObjectURL(f);
probe.preload="metadata";
probe.onloadedmetadata=()=>finish({duration:Math.max(serverDimensions.duration,Number.isFinite(probe.duration)?probe.duration:0),width:Number(probe.videoWidth)||serverDimensions.width,height:Number(probe.videoHeight)||serverDimensions.height});
probe.onerror=()=>finish(serverDimensions);
probe.src=objectUrl;
}catch{finish(serverDimensions);}
});

if(data.mimeType!=="video/mp4"||!/\.mp4$/i.test(String(data.name||""))){
throw new Error("The server did not confirm that this upload was converted to MP4. The video details were not published.");
}

const publishingChannelSnap=await get(ref(db,"channels/"+currentChannelId));
const publishingChannel=publishingChannelSnap.val()||{};
selectedCollaboratorId=String(selectedCollaboratorId||"").trim();
let collaborationInvite=null;
if(selectedCollaboratorId){
const collaboratorSnap=await get(ref(db,"channels/"+selectedCollaboratorId));
if(!collaboratorSnap.exists())throw new Error("The selected collaboration channel no longer exists.");
const collaborator=collaboratorSnap.val()||{};
if(!collaborator.ownerId||collaborator.ownerId===currentUser.uid)throw new Error("Choose another creator’s channel.");
collaborationInvite={channelId:selectedCollaboratorId,channelName:String(collaborator.name||"Unnamed Channel"),ownerId:collaborator.ownerId,invitedUid:collaborator.ownerId,status:"pending",invitedAt:Date.now()};
}

const asShort=requested!=="video"&&tvPortrait({videoWidth:mediaDimensions.width,videoHeight:mediaDimensions.height,duration:mediaDimensions.duration});
if(requested==="short"&&!asShort)throw Error("The final file does not meet the portrait and 60-second limits. Choose Video.");
if(currentChannelId!==uploadSeries.channelId)throw Error("Channel changed. Switch back before publishing.");
const videoRecord={
seriesId:uploadSeries.value,
title:t,
channelName:String(publishingChannel.name||"Unnamed Channel"),
thumbnail:thumbnailUrl,
thumbnailFileId:thumbnailFileId,
videoUrl:playableUrl,
serverBase:serverBase,
driveFileId:driveFileId,

driveUrl:driveUrl,
previewUrl:previewUrl,
description:d,
videoWidth:mediaDimensions.width,
videoHeight:mediaDimensions.height,
aspectRatio:mediaDimensions.width&&mediaDimensions.height?mediaDimensions.width/mediaDimensions.height:null,
durationSeconds:mediaDimensions.duration,
isShort:asShort,
premiere:premiere.checked,
premiumOnly:videoAccess.value==="premium",
playlistIds:Array.from(uploadPlaylistChoices.querySelectorAll(".upload-playlist-choice:checked")).map(input=>input.value),
fileSignature,watchSeconds:0,
videoType:videoType.value||"",
madeForKids:madeForKids.checked,
commentsDisabled:madeForKids.checked,
views:0,
likes:0,
dislikes:0,
likedBy:{},
dislikedBy:{},
channelId:currentChannelId,
collaboratorChannelIds:[],
collaborationInvites:collaborationInvite?{[selectedCollaboratorId]:collaborationInvite}:{},
ownerId:currentUser.uid,
ownerEmail:currentUser.email||"",
uploaded:new Date().toISOString(),
scheduledAt:scheduledAt,
publishedAt:scheduledAt?null:Date.now(),
banned:false,
mimeType:"video/mp4",
fileFormat:"mp4"
};

progressText.textContent="Saving video details to ThoVid...";
const savePromise=set(r,videoRecord);
let saveTimer;
try{
await Promise.race([
savePromise,
new Promise((_,reject)=>{saveTimer=setTimeout(()=>reject(new Error("ThoVid did not confirm the video details save within 30 seconds. The MP4 is already stored on the server; check your videos before trying another upload.")),30000);})
]);
}finally{clearTimeout(saveTimer);}

tvSave("published-"+fileSignature,r.key);tvSave(resumeKey,null);
progressText.textContent="Video details saved. Finishing publication...";
let collaborationDeliveryFailed = false;
if(collaborationInvite){
const invitationSent=await createNotification(collaborationInvite.invitedUid,{
title:"Video collaboration invitation",
message:String(publishingChannel.name||"A creator")+" invited your channel to collaborate on “"+t+"”. Accept to show the video on both channels.",
type:"collaboration_invite",
videoId:r.key,
channelId:currentChannelId,
collaboratorChannelId:selectedCollaboratorId
});
collaborationDeliveryFailed = !invitationSent;
if(!invitationSent){
console.error("Collaboration invitation was not delivered; the recipient-side recovery will retry when they sign in.", {
invitedUid: collaborationInvite.invitedUid,
invitedChannelId: selectedCollaboratorId,
videoId: r.key
});
}
}

const selectedPlaylistIds=Array.from(uploadPlaylistChoices.querySelectorAll(".upload-playlist-choice:checked")).map(input=>input.value);
if(selectedPlaylistIds.length){
void addVideoToSelectedPlaylists(r.key,selectedPlaylistIds).catch(error=>
console.warn("Video was published, but playlist linking could not finish:",error)
);
}
lastUploadTime=now;
// These optional background tasks must never keep the upload dialog stuck on
// "Saving video information..." after the video record has been committed.
void thovidAiWakeAfterUpload();

if(!scheduledAt){
void (async()=>{
try{
const uploadedVideo=(await get(ref(db,"videos/"+r.key))).val()||{};
await notifyChannelSubscribers(uploadedVideo,r.key);
}catch(notificationError){
console.warn("New video notifications could not be sent:",notificationError);
}
})();
}

closeSiteBox();

showMessage(
(collaborationDeliveryFailed
? "Video published, but the collaboration notification could not be confirmed. The invitation is saved and will be recovered when the invited channel owner signs in."
: (scheduledAt?"Video uploaded and scheduled.":"Video uploaded and published."))
);


} catch (e) {
format.disabled=file.disabled=false;
upload.disabled = false;
cancel.disabled = false;

progressText.textContent =
"Upload failed: " + (e.message || "Unknown error.");

console.error("ThoVid: Video upload failed.", e);

showMessage(
"Upload failed: " +
(e.message || "Unknown error.")
);
}

};

bs.append(cancel,upload);

const note=document.createElement("div");
note.style.fontSize="12px";
note.style.color="#666";
note.style.marginTop="8px";
note.textContent=
"Sometimes if the server is busy, the video may take a long time to be uploaded";

b.append(
h,formatLabel,format,vertical,
title,
thumbLabel,
thumb,
thumbnailControls.button,
thumbnailControls.status,
thumbnailControls.preview,
fileLabel2,
file,
fileLabel,
desc,
accessLabel,
videoAccess,

accessHelp,
playlistLabel,
playlistHelp,
uploadPlaylistChoices,
uploadSeries.box,
collaborationLabel,
collaborationSearch,
collaborationOptions,
collaborationHelp,
typeLabel,
videoType,
kidsLabel,
previewTitle,
previewVideo,
scheduleLabel,
schedule,premiereOption,
progress,
progressText,
note,
bs
);

$("site-box-container").innerHTML="";
$("site-box-container").appendChild(b);
$("site-box-container").style.display="flex";
void loadUploadPlaylistChoices(uploadPlaylistChoices);
}

// Upload split-button: the main action opens the existing video uploader.
$("upload-video-btn").onclick=openUploadVideoDialog;

const uploadMenu=$("upload-options-menu");
const uploadMenuToggle=$("upload-menu-toggle");

function closeUploadOptions(){
if(uploadMenu)uploadMenu.hidden=true;
if(uploadMenuToggle)uploadMenuToggle.setAttribute("aria-expanded","false");
}

uploadMenuToggle?.addEventListener("click",event=>{
event.stopPropagation();
if(!uploadMenu)return;
uploadMenu.hidden=!uploadMenu.hidden;
uploadMenuToggle.setAttribute("aria-expanded",String(!uploadMenu.hidden));
});

$("upload-menu-video")?.addEventListener("click",()=>{
closeUploadOptions();
openUploadVideoDialog("video");
});

const uploadShort=tvButton("Upload Short",()=>{closeUploadOptions();openUploadVideoDialog("short")});
uploadShort.id="upload-menu-short";uploadShort.setAttribute("role","menuitem");
$("upload-menu-video")?.after(uploadShort);
$("upload-menu-live")?.addEventListener("click",()=>{
closeUploadOptions();
thovidOpenLive();
});

document.addEventListener("click",event=>{
if(!event.target.closest("#masthead-upload-wrap"))closeUploadOptions();
});

document.addEventListener("keydown",event=>{
if(event.key==="Escape")closeUploadOptions();
});

// A series has public channel metadata. Membership lives on the video so a
// scheduled upload, edit or deletion needs only one video write.
// Crop once on the creator's device and keep the public artwork small.
async function prepareSeriesPoster(file){
if(!file||!/^image\/(jpeg|png|webp)$/i.test(file.type)||file.size>12*1024*1024)throw Error("Choose a JPG, PNG or WebP image up to 12 MB.");
const image=await createImageBitmap(file);
try{
const w=Math.min(image.width,image.height*2/3),h=w*1.5;
if(w<120)throw Error("Choose a larger picture, at least 120 × 180 pixels.");
const canvas=tvNode("canvas");canvas.width=400;canvas.height=600;
const ctx=canvas.getContext("2d");
ctx.fillStyle="#151922";ctx.fillRect(0,0,400,600);
ctx.drawImage(image,(image.width-w)/2,(image.height-h)/2,w,h,0,0,400,600);
for(const quality of [.84,.72,.56,.4,.25]){
const url=canvas.toDataURL("image/webp",quality);
if(url.length<95000)return url;
}
throw Error("Try a simpler or smaller picture.");
}finally{image.close()}
}
function validPoster(value){
return typeof value==="string"&&value.length<95000&&/^data:image\/(webp|png|jpeg);base64,/.test(value);
}
let seriesContext=null,seriesLoadFailed=false;
async function readSeries(channelId){
const snap=await get(ref(db,channelPlaylistPath(channelId)));
return Object.entries(snap.val()||{}).filter(([,item])=>item?.kind==="series")
.sort((a,b)=>String(a[1].name).localeCompare(String(b[1].name)));
}
function labeledField(name,input){
const label=tvNode("label");
label.className="tv-field";
label.append(tvNode("strong",name),input);
return label;
}
function seriesDialog(heading){
const dialog=tvNode("dialog"),body=tvNode("div"),footer=tvNode("div"),notice=tvNode("div");
dialog.className="site-box tv-series-dialog";
dialog.setAttribute("aria-label",heading);
notice.setAttribute("role","alert");
footer.className="site-box-buttons";
footer.append(tvButton("Cancel",()=>dialog.close()));
dialog.append(tvNode("h2",heading),body,notice,footer);
document.body.append(dialog);
dialog.onclose=()=>dialog.remove();
dialog.showModal();
return {dialog,body,footer,notice};
}
function seriesSlug(text){
return String(text||"").normalize("NFKD").toLowerCase().replace(/[\u0300-\u036f]/g,"").replace(/[^a-z0-9]+/g,"-").slice(0,50).replace(/^-+|-+$/g,"")||"show";
}
function seriesURL(channelId,id,item){
return location.origin+"/series/"+seriesSlug(item.slug||item.name)+"/"+encodeURIComponent(channelId)+"/"+encodeURIComponent(id);
}
function seriesCopyButton(url){
return tvButton("Copy link",async button=>{
try{
await navigator.clipboard.writeText(url);
button.textContent="Copied!";
setTimeout(()=>button.textContent="Copy link",1800);
}catch{prompt("Copy this series link",url)}
});
}
function seriesForm(channelId,done,id="",item={}){
const {dialog,body,footer,notice}=seriesDialog(id?"Edit series":"Create series");
const name=tvNode("input"),description=tvNode("textarea");
name.maxLength=100;name.value=item.name||"";
const path=channelPlaylistPath(channelId);
const target=id?ref(db,path+"/"+id):push(ref(db,path));
const slug=tvNode("input"),previewURL=tvNode("small");
slug.maxLength=50;slug.value=item.slug||"";
const link=()=>seriesURL(channelId,target.key,{name:name.value,slug:slug.value.trim()});
function previewLink(){
slug.placeholder=seriesSlug(name.value);
previewURL.textContent=link();
}
name.oninput=slug.oninput=previewLink;previewLink();
const linkField=labeledField("Custom link name",slug);
linkField.append(previewURL);previewURL.style.overflowWrap="anywhere";
description.maxLength=1000;description.rows=4;description.value=item.description||"";
const upload=tvNode("input"),preview=tvNode("img"),art=tvNode("div");
upload.type="file";upload.accept="image/jpeg,image/png,image/webp";upload.required=!validPoster(item.poster);
let poster=validPoster(item.poster)?item.poster:"";
preview.alt="Poster";preview.hidden=!poster;if(poster)preview.src=poster;
art.className="tv-poster-input";
const label=labeledField("Series poster (required)",upload);
label.append(tvNode("small","JPG, PNG or WebP · 2:3 portrait. Other shapes are cropped to the center."));
art.append(preview,label);
upload.onchange=async()=>{
if(!upload.files.length)return;
upload.disabled=save.disabled=true;notice.textContent="Preparing preview…";
try{
poster=await prepareSeriesPoster(upload.files[0]);preview.src=poster;preview.hidden=false;notice.textContent="";
}catch(e){upload.value="";notice.textContent="Cannot use that poster. "+e.message}
finally{upload.disabled=save.disabled=false}
};
body.append(labeledField("Series name",name),linkField,art,labeledField("Description (optional)",description),tvNode("small","Your poster, title and description are public."));
name.focus();
const save=tvButton(id?"Save changes":"Create series",async()=>{
const title=name.value.trim();
if(!title){notice.textContent="Enter a series name.";name.focus();return}
if(!poster){notice.textContent="Choose a series poster first.";upload.focus();return}
footer.firstChild.disabled=upload.disabled=true;
dialog.oncancel=e=>e.preventDefault();
try{
const uid=currentUser?.uid;
if(!uid||uid!==(await get(ref(db,"channels/"+channelId+"/ownerId"))).val()||(id&&item.ownerId!==uid))throw Error("Only the channel owner can change this series.");
const data={name:title,slug:seriesSlug(slug.value.trim()||title),poster,description:description.value.trim(),updatedAt:Date.now()};
if(id)await update(target,data);
else await set(target,{...data,kind:"series",visibility:"public",ownerId:uid,createdAt:data.updatedAt});
done(target.key,title);
const url=seriesURL(channelId,target.key,data);
const open=tvNode("a","Open series");
open.href=url;open.target="_blank";open.rel="noopener";
const field=tvNode("input");field.readOnly=true;field.value=url;field.onclick=()=>field.select();
dialog.querySelector("h2").textContent=id?"Series updated":"Series created";
body.replaceChildren(labeledField("Your series link",field),open);
footer.replaceChildren(seriesCopyButton(url),tvButton("Done",()=>dialog.close()));
}catch(e){notice.textContent="Could not save series. "+e.message}
finally{footer.firstChild.disabled=upload.disabled=false;dialog.oncancel=null}
});
save.className="site-box-primary";footer.append(save);
name.onkeydown=e=>{if(e.key==="Enter"&&!e.isComposing)save.click()};
}
function seriesPicker(channelId,initial=""){
const box=tvNode("div"),summary=tvNode("span",initial?"Current series":"No series");
box.className="tv-series-picker";
let selected=initial;
function choose(id,name){
selected=id;summary.textContent=id?name:"No series";
}
function create(){
seriesForm(channelId,(id,name)=>{choose(id,name);refreshSeries(channelId)});
}
const browse=tvButton("Choose series",async()=>{
const {dialog,body,footer,notice}=seriesDialog("Choose series");
const search=tvNode("input"),list=tvNode("div");
search.type="search";search.placeholder="Search series";search.setAttribute("aria-label",search.placeholder);
body.append(search,list);search.focus();
footer.append(tvButton("Create series",()=>{dialog.close();create()}));
list.textContent="Loading series…";
try{
const rows=await readSeries(channelId);
function render(){
list.replaceChildren();
for(const [id,item] of [["",{name:"No series"}],...rows]){
if(id&&!item.name.toLowerCase().includes(search.value.trim().toLowerCase()))continue;
const button=tvButton(item.name,()=>{choose(id,item.name);dialog.close()});
button.setAttribute("aria-pressed",String(id===selected));
list.append(button);
}
if(list.childElementCount===1)list.append(tvNode("p",rows.length?"No matching series.":"Create your first series below."));
}
search.oninput=render;render();
}catch(e){notice.textContent=e.message;list.textContent="Could not load series."}
});
box.append(tvNode("strong","Series"),summary,browse,tvButton("Create series",create));
if(initial)readSeries(channelId).then(rows=>{
if(selected===initial)summary.textContent=rows.find(([id])=>id===initial)?.[1].name||"Unavailable series";
}).catch(()=>{});
return {box,channelId,get value(){return selected||null}};
}
function refreshSeries(channelId,key,changes){
if(seriesContext?.channelId!==channelId)return;
if(!key)seriesContext.catalog=null;
if(key&&seriesContext.videos[key])Object.assign(seriesContext.videos[key],changes);
void renderSeries();
}
function addSeriesVideo(ctx,id,rows){
const {channelId,keys,videos,channels}=ctx;
const {dialog,body,notice}=seriesDialog("Add a video");
const search=tvNode("input"),list=tvNode("div");
search.type="search";search.placeholder="Search your videos";search.setAttribute("aria-label",search.placeholder);
body.append(search,list);search.focus();
function render(){
list.replaceChildren();
for(const key of keys){
const v=videos[key];
if(v.channelId!==channelId||v.ownerId!==channels[channelId].ownerId||v.seriesId===id)continue;
const title=String(v.title||"Untitled");
if(!title.toLowerCase().includes(search.value.trim().toLowerCase()))continue;
const previous=rows.find(([other])=>other===v.seriesId);
const button=tvButton(title+(previous?" · Move from "+previous[1].name:""),async()=>{
if(previous&&!confirm("Move this video out of "+previous[1].name+" and into this series?"))return;
try{
const videoRef=ref(db,"videos/"+key);
const before=(await get(videoRef)).val();
if(!before||before.ownerId!==currentUser?.uid||before.channelId!==channelId||(before.seriesId||null)!==(v.seriesId||null))throw Error("The video changed. Refresh the channel and try again.");
await update(videoRef,{seriesId:id});
dialog.close();
refreshSeries(channelId,key,{seriesId:id});
}catch(e){notice.textContent=e.message}
});
button.className="tv-video-choice";list.append(button);
}
if(!list.childElementCount)list.append(tvNode("p","No matching videos to add."));
}
search.oninput=render;render();
}
function seriesCover(item,episode){
const frame=tvNode("span");frame.className="tv-poster";
const img=tvNode("img");img.alt="";img.loading="lazy";
const fallback=tvNode("strong",item.name);frame.append(fallback);
if(validPoster(item.poster)){
img.onerror=()=>img.remove();img.src=item.poster;
}else if(episode?.thumbnail||episode?.thumbnailFileId){
loadThumbnailWithServerFallback(img,episode);
}else return frame;
frame.append(img);
return frame;
}
function seriesCount(n){return n+" episode"+(n===1?"":"s")}
function seriesVisibility(hasSeries){
const tab=document.querySelector('[data-channel-tab="series"]'),panel=$("channel-series-panel");
tab.hidden=!hasSeries;
tab.style.setProperty("display",hasSeries?"inline-block":"none","important");
if(!hasSeries&&tab.classList.contains("active"))document.querySelector('[data-channel-tab="home"]').click();
panel.hidden=!hasSeries;
panel.style.display=hasSeries&&document.querySelector('[data-channel-tab="home"].active,[data-channel-tab="series"].active')?"block":"none";
}
async function deleteChannelSeries(ctx,id,item){
const {channelId}=ctx,uid=currentUser?.uid;
if(!uid||item.ownerId!==uid||ctx!==seriesContext)throw Error("Only the channel owner can delete this series.");
if(!confirm('Delete “'+item.name+'”? All videos will stay on your channel.'))return;
const path=channelPlaylistPath(channelId)+"/"+id;
const [owner,record,snapshot]=await Promise.all([get(ref(db,"channels/"+channelId+"/ownerId")),get(ref(db,path)),get(ref(db,"videos"))]);
const current=record.val();
if(ctx!==seriesContext||currentUser?.uid!==uid||owner.val()!==uid||current?.kind!=="series"||current.ownerId!==uid||current.name!==item.name)throw Error("Series changed. Refresh the channel and try again.");
const edits={[path]:null},keys=[];
for(const [key,v] of Object.entries(snapshot.val()||{})){
if(v?.ownerId===uid&&v.channelId===channelId&&v.seriesId===id){
edits["videos/"+key+"/seriesId"]=null;keys.push(key);
}
}
await update(ref(db),edits);
for(const key of keys)if(ctx.videos[key]?.seriesId===id)delete ctx.videos[key].seriesId;
if(ctx===seriesContext)refreshSeries(channelId);
}
async function renderSeries(){
const panel=$("channel-series-panel"),ctx=seriesContext;
const content=tvNode("div","Loading series…");panel.replaceChildren(content);
const retry=()=>{content.replaceChildren(tvNode("p","Series could not be loaded."),tvButton("Try again",()=>openChannel(currentViewedChannelId)))};
if(!ctx){if(seriesLoadFailed)retry();return}
const {channelId,channels,keys,videos}=ctx;
const uid=channels[channelId]?.ownerId;
const owner=uid&&uid===currentUser?.uid;
try{
const rows=(await (ctx.catalog??=readSeries(channelId))).filter(([,item])=>item.ownerId===uid);
if(!content.isConnected||ctx!==seriesContext)return;
seriesVisibility(rows.length>0);
if(!rows.length){content.replaceChildren();return}
const header=tvNode("div");header.className="tv-series-bar";
header.append(tvNode("h3","Series"));
const home=!!document.querySelector('[data-channel-tab="home"].active');
if(home&&rows.length)header.append(tvButton("View all ›",()=>document.querySelector('[data-channel-tab="series"]').click()));
if(owner)header.append(tvButton("Create series",()=>seriesForm(channelId,()=>refreshSeries(channelId))));
content.replaceChildren(header);

const grid=tvNode("div");grid.className="tv-shows"+(home?" tv-show-shelf":"");
for(const [id,item] of rows){
const episodes=keys.filter(k=>videos[k].channelId===channelId&&videos[k].ownerId===uid&&videos[k].seriesId===id).reverse();
const entry=tvNode("article");
entry.dataset.search=[item.name,...episodes.map(k=>videos[k].title)].join(" ").toLowerCase();
const open=tvNode("a");open.className="tv-show-card";
open.href=seriesURL(channelId,id,item);
open.append(seriesCover(item,videos[episodes[0]]),tvNode("strong",item.name),tvNode("small",seriesCount(episodes.length)));
entry.append(open);
const actions=tvNode("div");
actions.append(seriesCopyButton(open.href));
entry.append(actions);
if(owner){
actions.append(tvButton("Add video",()=>addSeriesVideo(ctx,id,rows)),tvButton("Edit series",()=>seriesForm(channelId,()=>refreshSeries(channelId),id,item)),tvButton("Delete series",()=>deleteChannelSeries(ctx,id,item)));
}
grid.append(entry);
}
content.append(grid);
const search=document.querySelector('#tv-channel-tools input[type="search"]');
if(search?.value)search.oninput();
}catch(e){ctx.catalog=null;console.warn("Channel series:",e);retry()}
}
function installSeries(){
const tab=tvNode("button","Series");tab.type="button";tab.hidden=true;tab.style.setProperty("display","none","important");tab.dataset.channelTab="series";tab.className="channel-tab";
document.querySelector('[data-channel-tab="playlists"]').after(tab);
const panel=tvNode("section");panel.id="channel-series-panel";panel.style.display="none";
const shorts=$("channel-shorts-panel");
$("channel-videos-panel").after(shorts,panel);
const style=tvNode("style",`
.tv-series-dialog::backdrop{background:#0008}
dialog.tv-series-dialog{width:480px;max-width:94vw;max-height:88dvh;overflow:auto;color:inherit}
.tv-series-dialog h2{margin:0 0 14px;font-size:19px}
.tv-series-dialog input[type=search]+div{max-height:42dvh;overflow:auto}
.tv-series-dialog .tv-video-choice,.tv-series-dialog [aria-pressed]{display:block;text-align:left;width:100%;padding:10px;margin:4px 0;overflow-wrap:anywhere}
.tv-series-dialog [aria-pressed=true],.tv-edit-nav button[aria-pressed=true]{background:#065fd4;color:white}
.tv-series-dialog [aria-pressed=true]:before{content:"✓  "}
.tv-series-picker,.tv-series-bar,.tv-edit-nav{display:flex;align-items:center;gap:7px;flex-wrap:wrap}
.tv-series-picker{padding:10px 0;border-block:1px solid #aaa7;margin:12px 0}
.tv-series-picker span,.tv-series-bar h3{flex:1 1 110px;overflow-wrap:anywhere}
#channel-series-panel{margin:6px 0 24px;min-width:0}
.tv-series-bar h3{font-size:19px;margin:14px 0}
.tv-shows{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(170px,100%),1fr));gap:22px 14px}
.tv-shows article{min-width:0}
.tv-shows article>div{display:flex;flex-wrap:wrap;gap:4px;margin-top:7px}
.tv-shows article>div button{font-size:12px;margin:0;padding:5px}
.tv-shows a.tv-show-card{text-decoration:none;display:grid;width:100%;margin:0;padding:0;gap:5px;background:transparent!important;text-align:left;white-space:normal;border:0;color:inherit!important;grid-template-columns:minmax(0,1fr)}
.tv-show-card strong{font-size:16px;overflow-wrap:anywhere}
.tv-show-card small{font-size:13px;opacity:.8}
.tv-poster{display:grid;place-items:center;position:relative;aspect-ratio:2/3;width:100%;overflow:hidden;color:white;background:linear-gradient(145deg,#142843,#67315d 80%,#bc5740);margin-bottom:4px}
.tv-poster strong{font-size:20px;text-align:center;padding:10px;overflow-wrap:anywhere;max-width:100%}
.tv-poster img{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;transition:transform .22s}
.tv-show-card:hover img,.tv-show-card:focus-visible img{transform:scale(1.04)}
.tv-show-card:hover>strong{text-decoration:underline}
.tv-show-shelf{display:flex;overflow-x:auto;padding:3px 2px 10px;scroll-snap-type:x proximity}
.tv-show-shelf article{flex:0 0 clamp(155px,17vw,200px);scroll-snap-align:start}
.tv-poster-input{display:flex;align-items:center;gap:12px;margin:8px 0 14px}
.tv-poster-input label{min-width:0;overflow-wrap:anywhere}
.tv-poster-input img{width:84px;height:126px;background:#222;object-fit:cover}
.tv-series-dialog [role=alert]{color:#c13a22;margin-top:6px}
@media(max-width:600px){
.tv-shows{grid-template-columns:repeat(2,minmax(0,1fr));gap:14px 10px}
.tv-show-shelf article{flex-basis:46%}
}
.site-box.tv-edit{width:740px;max-height:92dvh;display:flex;flex-direction:column}
.tv-edit-nav{padding-bottom:10px;border-bottom:1px solid #aaa7}
.tv-edit-body{overflow:auto;padding:12px 4px;min-height:0}
.tv-edit-body section:not([hidden]){display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(min(250px,100%),1fr));align-items:start}
.tv-edit-body section[hidden]{display:none!important}
.tv-edit-body section>*{min-width:0}
.tv-edit-body section:first-child>:is(:first-child,:nth-child(2),.tv-series-picker),.tv-edit-body section:last-child>*{grid-column:1/-1}
.tv-field{display:grid;gap:5px;margin:0 0 8px;font-size:14px}
.tv-field :is(input,textarea,select){width:100%;min-width:0;margin:0;padding:8px;font:inherit}
.tv-edit input[type=checkbox]{display:inline-block;width:auto;margin-right:5px}
.tv-edit .site-box-buttons{border-top:1px solid #aaa7;padding-top:12px;margin:0;flex-wrap:wrap}
.tv-edit .site-box-danger{margin-right:auto}
`);
document.head.append(style);
}

function openEditModal(v,key,titleElem,imgElem){
if(!key||key==="undefined")return showMessage("Missing video ID.");
if(!currentUser||v.ownerId!==currentUser.uid){
return showMessage("You can only edit your own videos.")
}

if(v.banned&&banIsActive(v.ban)){
return showMessage("This video is banned.")
}

const b=document.createElement("div");
b.className="site-box";

const h=document.createElement("div");
h.className="site-box-title";
h.textContent="Edit video";
const editSeries=v.channelId?seriesPicker(v.channelId,v.seriesId):null;
const status=tvNode("div");status.setAttribute("role","alert");

const title=document.createElement("input");
title.value=v.title||"";

const thumb=document.createElement("input");
thumb.value=v.thumbnail||"";

const url=document.createElement("input");
url.value=v.videoUrl||"";

const desc=document.createElement("textarea");
desc.value=v.description||"";

const typeLabel=document.createElement("label");
typeLabel.textContent="Video type (optional)";
const videoType=document.createElement("select");
videoType.innerHTML='<option value="">None</option><option>Horror</option><option>Gaming</option><option>Education</option><option>Entertainment</option><option>Music</option><option>Sports</option><option>News</option><option>Science</option><option>Documentary</option><option>Technology</option><option>Comedy</option><option>Animation</option><option>Vlogs</option><option>Tutorials</option><option value="Other">Other</option>';
videoType.value=v.videoType||"";
const kidsLabel=document.createElement("label");
const madeForKids=document.createElement("input");
madeForKids.type="checkbox";
madeForKids.checked=!!v.madeForKids;
kidsLabel.append(madeForKids,document.createTextNode(" Made for kids (disables comments)"));

// Collaboration can be changed after publishing: add channels by search or remove
// accepted collaborators / outstanding invitations before saving the video.
let editedCollaboratorIds=[...new Set([...getVideoCollaboratorIds(v),...(Array.isArray(v.collaboratorChannelIds)?v.collaboratorChannelIds:[])])];
let editedInvites={...(v.collaborationInvites||{})};
const newCollaborationInvites=[];
const editCollabTitle=document.createElement("strong");
editCollabTitle.textContent="Collaborators";
editCollabTitle.style.display="block";
editCollabTitle.style.margin="12px 0 4px";
const editCollabSearch=document.createElement("input");
editCollabSearch.type="search";
editCollabSearch.placeholder="Search for a channel to add...";
editCollabSearch.setAttribute("list","edit-collaboration-channel-options-"+key);
editCollabSearch.style.display="block";
editCollabSearch.style.width="100%";
const editCollabOptions=document.createElement("datalist");
editCollabOptions.id="edit-collaboration-channel-options-"+key;
const editCollabHelp=document.createElement("small");
editCollabHelp.textContent="Add another creator's channel. They must accept the invitation before appearing as a collaborator.";
editCollabHelp.style.display="block";
editCollabHelp.style.color="#666";
const editCollabList=document.createElement("div");
editCollabList.style.margin="7px 0";
const editCollabNameToIds=new Map();
let editCollabSelectedId="";
const editCollabChannels={};
const renderEditCollaborators=()=>{
editCollabList.replaceChildren();
const shown=new Set([...editedCollaboratorIds,...Object.entries(editedInvites).filter(([,invite])=>invite&&invite.status==="pending").map(([id])=>id)]);
if(!shown.size){editCollabList.textContent="No collaborators added.";return;}
shown.forEach(id=>{
const invite=editedInvites[id]||{};
const row=document.createElement("div");
row.style.cssText="display:flex;align-items:center;justify-content:space-between;gap:8px;padding:5px 0;border-bottom:1px solid #eee";
const name=document.createElement("span");
name.textContent=String(editCollabChannels[id]?.name||invite.channelName||"Channel");
const status=document.createElement("small");
status.textContent=editedCollaboratorIds.includes(id)?"Collaborator": "Invitation pending";
const removeCollab=document.createElement("button");
removeCollab.type="button";
removeCollab.textContent="Remove";
removeCollab.onclick=()=>{
editedCollaboratorIds=editedCollaboratorIds.filter(existing=>existing!==id);
if(editedInvites[id])editedInvites[id]={...editedInvites[id],status:"removed",removedAt:Date.now()};
renderEditCollaborators();
};
const info=document.createElement("div");
info.style.cssText="display:flex;flex-direction:column;min-width:0";
info.append(name,status);row.append(info,removeCollab);editCollabList.appendChild(row);
});
};
void (async()=>{
try{
const snap=await get(ref(db,"channels"));const channels=snap.val()||{};
Object.entries(channels).forEach(([id,channel])=>{
if(!id||!channel||id===v.channelId||channel.ownerId===currentUser.uid||channelIsUnavailable(channel))return;
editCollabChannels[id]=channel;
const name=String(channel.name||"Unnamed Channel").slice(0,60);
const keyName=name.trim().toLocaleLowerCase();
const ids=editCollabNameToIds.get(keyName)||[];ids.push(id);editCollabNameToIds.set(keyName,ids);
const option=document.createElement("option");option.value=name;editCollabOptions.appendChild(option);
});
renderEditCollaborators();
}catch(error){editCollabHelp.textContent="Could not load channels. Try again later.";console.warn("Edit video collaboration channels:",error);}
})();
editCollabSearch.addEventListener("input",()=>{
const matches=editCollabNameToIds.get(editCollabSearch.value.trim().toLocaleLowerCase())||[];
editCollabSelectedId=matches.length===1?matches[0]:"";
});
const addEditCollaborator=document.createElement("button");
addEditCollaborator.type="button";
addEditCollaborator.textContent="Add channel";
addEditCollaborator.onclick=()=>{
const id=editCollabSelectedId;
if(!id||!editCollabChannels[id])return showMessage("Choose a channel from the search suggestions first.");
if(editedCollaboratorIds.includes(id)||editedInvites[id]?.status==="pending")return showMessage("That channel is already a collaborator or has a pending invitation.");
const channel=editCollabChannels[id];
editedInvites[id]={channelId:id,channelName:String(channel.name||"Unnamed Channel"),ownerId:channel.ownerId,invitedUid:channel.ownerId,status:"pending",invitedAt:Date.now()};
newCollaborationInvites.push(id);
editCollabSearch.value="";editCollabSelectedId="";
renderEditCollaborators();
};

const bs=document.createElement("div");
bs.className="site-box-buttons";

const cancel=document.createElement("button");
cancel.textContent="Cancel";
cancel.onclick=closeSiteBox;

const del=document.createElement("button");
del.textContent="Delete";
del.className="site-box-danger";

const save=document.createElement("button");
save.textContent="Save";
save.className="site-box-primary";

save.onclick=async()=>{
const t=title.value.trim();
const th=thumb.value.trim();
const u=url.value.trim();
const d=desc.value.trim();

if(!t||(!th&&!v.thumbnailFileId)||(!u&&!v.driveFileId)){
status.textContent="Check the title in Details and the thumbnail and video URLs in Media.";return
}

save.disabled=cancel.disabled=del.disabled=true;
try{
const changes={
title:t,
thumbnail:th,
description:d,
videoType:videoType.value||"",
madeForKids:madeForKids.checked,
commentsDisabled:madeForKids.checked
};

if(u)changes.videoUrl=u;
if(editSeries&&editSeries.value!==(v.seriesId||null))changes.seriesId=editSeries.value;

changes.collaboratorChannelIds=editedCollaboratorIds;
changes.collaborationInvites=editedInvites;
await update(
ref(db,"videos/"+key),
changes
);
let collaborationDeliveryFailed=false;
for(const collaboratorId of newCollaborationInvites){
const invite=editedInvites[collaboratorId];
if(invite?.invitedUid&&invite.status==="pending"){
const sent=await createNotification(invite.invitedUid,{
title:"Video collaboration invitation",
message:String(v.channelName||"A creator")+" invited your channel to collaborate on “"+t+"”. Accept to show the video on both channels.",
type:"collaboration_invite",
videoId:key,
channelId:v.channelId,
collaboratorChannelId:collaboratorId
});
if(!sent)collaborationDeliveryFailed=true;
}
}

Object.assign(v,changes);
refreshSeries(v.channelId,key,changes);
titleElem.textContent=t;
loadThumbnailWithServerFallback(imgElem,v);

closeSiteBox();

showMessage(collaborationDeliveryFailed?"Video saved, but at least one collaboration invitation could not be delivered. Check Firebase rules and the invited channel owner account.":"Video saved.")
}catch(e){
status.textContent="Could not save: "+e.message
}finally{save.disabled=cancel.disabled=del.disabled=false}
};

del.onclick=()=>showSiteBox(
"Delete Video",
"Are you sure you want to permanently delete this video and its comments?",
[
{text:"Cancel",action:closeSiteBox},
{
text:"Delete",
className:"site-box-danger",
action:async()=>{
closeSiteBox();

try{
await deleteVideoEverywhere(v,key);
if(titleElem.closest(".studio-video-item")){await loadStudio();if($("studio-videos").style.display==="block")await loadStudioVideos();}
showMessage("Video deleted.")
}catch(e){
showMessage("Could not delete video: "+e.message)
}
}
}
]
);

b.classList.add("tv-edit");
const nav=tvNode("div"),body=tvNode("div");
nav.className="tv-edit-nav";body.className="tv-edit-body";
desc.rows=5;
const details=tvNode("section"),media=tvNode("section"),people=tvNode("section");
details.append(labeledField("Title",title),labeledField("Description",desc),labeledField(typeLabel.textContent,videoType),kidsLabel);
if(editSeries)details.append(editSeries.box);
media.append(labeledField("Thumbnail URL",thumb),labeledField("Video URL",url));
people.append(editCollabTitle,editCollabSearch,editCollabOptions,addEditCollaborator,editCollabHelp,editCollabList);
for(const [name,section] of [["Details",details],["Media",media],["Collaborators",people]]){
const button=tvNode("button",name);button.type="button";
button.onclick=()=>{
for(const sibling of nav.children)sibling.setAttribute("aria-pressed",String(sibling===button));
for(const pane of body.children)pane.hidden=pane!==section;
body.scrollTop=0;
};
nav.append(button);body.append(section);
}
nav.firstChild.click();
save.textContent="Save changes";
bs.append(del,cancel,save);
b.append(h,nav,body,status,bs);

$("site-box-container").innerHTML="";
$("site-box-container").appendChild(b);
$("site-box-container").style.display="flex"
}

// Older hosts can return success for a Drive file they never saw. Check
// visibility before sending the action and recheck on the very same host.
async function legacyAssets(path,body){
const ids=[];
if(path.startsWith("/delete/")||body?.type==="video"){
const key=body?.target||new URLSearchParams(path.split("?")[1]).get("videoId");
const v=(await get(ref(db,"videos/"+key))).val();
if(!v?.driveFileId||(!body&&!path.startsWith("/delete/"+encodeURIComponent(v.driveFileId)+"?")))throw Error("Video changed. Refresh and retry.");
ids.push(v.driveFileId,v.thumbnailFileId);
}else if(path==="/profile/upload-artwork"||body?.action==="terminate"||path.includes("cleanup-terminated")){
const channelId=body instanceof FormData?body.get("channelId"):body.target||body.channelId;
const c=(await get(ref(db,"channels/"+channelId))).val();
if(!c)throw Error("Channel unavailable.");
for(const field of ["profilePic","banner"]){
if(body instanceof FormData&&field!==(body.get("kind")==="profile"?"profilePic":"banner"))continue;
if(!c[field+"DriveFileId"]&&String(c[field]||"").includes("drive.google.com"))throw Error("An updated media server is required for older artwork.");
ids.push(c[field+"DriveFileId"]);
}
}else if(body?.action!=="ban")throw Error("This action requires an updated ThoVid media server.");
return [...new Set(ids.filter(Boolean))];
}
async function checkLegacyDrive(host,ids,removed){
for(const id of ids){
if(!/^[\w-]+$/.test(id))throw Error("Invalid Drive file ID.");
const r=await fetch(host+"/debug/stream/"+encodeURIComponent(id),{cache:"no-store",signal:AbortSignal.timeout(20000)});
const info=await r.json(),meta=info.steps?.driveMetadata;
if(!r.ok||info.fileId!==id||!info.steps?.driveLogin?.ok||!meta||
(removed?!(meta.ok===false&&meta.status===404):meta.ok!==true))
throw Error(removed?"Drive removal could not be confirmed.":"This host cannot verify the Drive file.");
}
}
async function mediaRequest(path,body,method="POST"){
if(!currentUser)throw Error("Sign in again to manage media.");
const token=await currentUser.getIdToken(true);
const form=body instanceof FormData;
const servers=[...new Set(UPLOAD_SERVERS)];
const legacy=[];
let lastFailure="";
const request=(host,prefix)=>fetch(host+prefix+path,{
method,cache:"no-store",credentials:"omit",signal:AbortSignal.timeout(path.includes("delete-terminated")?180000:45000),
headers:{Authorization:"Bearer "+token,...(form||!body?{}:{"Content-Type":"application/json"})},
body:form?body:JSON.stringify(body)
});
for(const [index,host] of servers.entries()){
console.info("ThoVid media",path,"server",index+1,"of",servers.length,host);
try{
const response=await request(host,"/v2");
const data=await response.json().catch(()=>null);
if(response.status===404&&/Endpoint not found/i.test(data?.error||"")){
legacy.push(host);continue;
}
if(response.ok&&data?.success===true)return data;
const error=Error(data?.error||"HTTP "+response.status);
if(data?.success===false&&[400,401,403,409,413,415,422].includes(response.status))error.stop=true;
throw error;
}catch(error){
if(error.stop)throw error;
console.warn("ThoVid media request failed",host,error.message);
if(!lastFailure||!/Endpoint not found|^HTTP 404/i.test(error.message))lastFailure=error.message;
}
}
if(legacy.length){
const ids=await legacyAssets(path,body);
for(const host of legacy){
try{await checkLegacyDrive(host,ids,false);}catch(error){lastFailure=error.message;continue;}
const response=await request(host,"");
const data=await response.json().catch(()=>null);
if(!response.ok||data?.success!==true)throw Error(data?.error||"Server did not confirm the action.");
await checkLegacyDrive(host,ids,true);
if(method==="DELETE"){
const key=new URLSearchParams(path.split("?")[1]).get("videoId");
if(data.videoId!==key||data.fileId!==ids[0]||!data.videoDeleted)throw Error("Unexpected video deletion response.");
const record=ref(db,"videos/"+key);
if((await get(record)).val()?.driveFileId!==ids[0])throw Error("Video changed. Refresh and retry.");
await remove(ref(db,"videoComments/"+key));
await remove(record);
data.recordDeleted=true;
}
return data;
}
}
throw Error("No server confirmed this action after trying all "+servers.length+" servers. "+lastFailure);
}
async function deleteVideoEverywhere(video,key){
const id=String(video?.driveFileId||"").trim();
if(!id)throw Error("Missing Drive file ID. Video kept for review.");
const result=await mediaRequest("/delete/"+encodeURIComponent(id)+"?videoId="+encodeURIComponent(key),undefined,"DELETE");
if(!result.recordDeleted||!result.videoDeleted||result.fileId!==id||result.videoId!==key)throw Error("Video deletion was not confirmed. Refresh before retrying.");
tvCardsAt=0;
try{
const reportsSnap=await get(ref(db,"videoReports"));
for(const [reportId,report] of Object.entries(reportsSnap.val()||{})){
if(report?.videoId===key)await set(ref(db,"videoReports/"+reportId),null);
}
}catch(error){console.warn("Video deleted, but report cleanup was not permitted:",error);}
}

async function loadVideoChannel(channelId,token){
const card=$("video-channel-card");

if(!card||token!==videoPageToken)return;

if(!channelId){
card.style.display="none";
return
}

try{
const snap=await get(ref(db,"channels/"+channelId));

if(token!==videoPageToken||!$("video-channel-card"))return;

if(!snap.exists()){
card.style.display="none";
return
}

const c=snap.val();

if(channelIsUnavailable(c)){
card.style.display="none";
return
}

const pic=$("video-channel-pic");
const name=$("video-channel-name");
const owner=$("video-channel-owner");

pic.src=channelArtworkImageUrl(c,"profile");
pic.onerror=()=>pic.src=NO_PROFILE;


name.textContent=c.name||"Unnamed Channel";
owner.textContent="";

card.style.display="flex";

card.onclick=()=>{
stopVideoPlayback();
openChannel(channelId)
}
}catch(e){
console.error("Video channel:",e);
card.style.display="none"
}
}



// Native Google IMA pre-roll. The content player stays a normal HTML5 video
// element; an ad failure always resumes the original video instead of blocking it.
let thovidImaSdkPromise=null;
function loadThoVidAdScript(src){
return new Promise((resolve,reject)=>{
let script=[...document.scripts].find(item=>item.src===src);
if(script?.dataset.thovidLoaded==="true"){resolve();return;}
if(script?.dataset.thovidFailed==="true"){script.remove();script=null;}
const isNew=!script;
if(isNew){
script=document.createElement("script");
script.src=src;
script.async=true;
}
let settled=false;
const finish=(error)=>{
if(settled)return;
settled=true;
clearTimeout(timeout);
if(error){script.dataset.thovidFailed="true";reject(error);}
else{script.dataset.thovidLoaded="true";delete script.dataset.thovidFailed;resolve();}
};
const timeout=setTimeout(()=>finish(new Error("Timed out loading "+src)),7000);
script.addEventListener("load",()=>finish(null),{once:true});
script.addEventListener("error",()=>finish(new Error("Could not load "+src)),{once:true});
if(isNew)document.head.appendChild(script);
});
}
function loadThoVidImaSdk(){
if(!thovidImaSdkPromise){
thovidImaSdkPromise=loadThoVidAdScript("https://imasdk.googleapis.com/js/sdkloader/ima3.js")
.then(()=>{if(!window.google?.ima)throw new Error("Google IMA SDK did not initialize.");return window.google.ima;})
.catch(error=>{thovidImaSdkPromise=null;throw error;});
}
return thovidImaSdkPromise;
}
function shouldShowThoVidPreRoll(){
// Show a pre-roll on every eligible video.
// Premium viewers remain excluded by setupThoVidPreRoll.
return true;
}
async function setupThoVidPreRoll(player,token,adsAllowed){
if(!player)return;
player.playsInline=true;
if(!adsAllowed||isPremium||token!==videoPageToken||!shouldShowThoVidPreRoll()){
player.controls=true;
player.setAttribute("controls","");
return;
}

// Do not let viewers start the content video while the IMA SDK is still
// loading. Otherwise the first play event can happen before the ad listener
// exists, and that video session will never request its pre-roll.
player.controls=false;
player.removeAttribute("controls");
try{
const ima=await loadThoVidImaSdk();
if(token!==videoPageToken||!player.isConnected||isPremium){
if(player.isConnected){player.controls=true;player.setAttribute("controls","");}
return;
}
const wrap=player.closest(".thovid-ad-player-wrap");
if(!wrap){player.controls=true;player.setAttribute("controls","");return;}

const adContainer=document.createElement("div");
adContainer.className="thovid-ima-ad-container";
adContainer.setAttribute("aria-label","Video advertisement");
adContainer.style.cssText="position:absolute;inset:0;width:100%;height:100%;z-index:5;display:none;background:transparent;";
wrap.appendChild(adContainer);

const displayContainer=new ima.AdDisplayContainer(adContainer,player);
const loader=new ima.AdsLoader(displayContainer);
let manager=null,requested=false,disposed=false,resumed=false,started=false,timeout=null;

const clearAdTimeout=()=>{if(timeout){clearTimeout(timeout);timeout=null;}};
const resumeContent=()=>{
if(disposed||resumed)return;
resumed=true;
clearAdTimeout();
adContainer.style.display="none";
try{manager?.destroy();}catch(error){console.warn("ThoVid IMA manager cleanup:",error);}
manager=null;
if(token===videoPageToken&&player.isConnected){
const playPromise=player.play();
if(playPromise?.catch)playPromise.catch(error=>console.warn("ThoVid content playback needs a user click:",error.message));
}
};
const failOpen=error=>{
if(error)console.warn("ThoVid pre-roll failed; continuing with the video:",error);
resumeContent();
};
const adErrorHandler=event=>{
let message="The ad could not be played.";
try{message=event.getError()?.getMessage?.()||message;}catch{}
failOpen(new Error(message));
};

loader.addEventListener(ima.AdsManagerLoadedEvent.Type.ADS_MANAGER_LOADED,event=>{
if(disposed||resumed||token!==videoPageToken){try{event.getAdsManager(player).destroy();}catch{}return;}
clearAdTimeout();
try{
manager=event.getAdsManager(player);
manager.addEventListener(ima.AdErrorEvent.Type.AD_ERROR,adErrorHandler);
manager.addEventListener(ima.AdEvent.Type.CONTENT_RESUME_REQUESTED,resumeContent);
manager.addEventListener(ima.AdEvent.Type.ALL_ADS_COMPLETED,resumeContent);
manager.addEventListener(ima.AdEvent.Type.STARTED,()=>{
started=true;
clearAdTimeout();
// IMA overlays the ad on the content element; explicitly pause
// the underlying video/audio so it cannot run beneath the ad.
try{player.pause();}catch{}
});
adContainer.style.display="block";
manager.init(Math.max(1,player.clientWidth),Math.max(1,player.clientHeight),ima.ViewMode.NORMAL);
manager.start();
// If the ad server returns a manager but never starts an ad,
// fail open after a short grace period.
timeout=setTimeout(()=>{if(!started)failOpen(new Error("The ad did not start in time."));},15000);
}catch(error){failOpen(error);}
},false);
loader.addEventListener(ima.AdErrorEvent.Type.AD_ERROR,adErrorHandler,false);

const requestAdOnPlay=()=>{
if(requested||disposed||token!==videoPageToken)return;
requested=true;
player.pause();
try{
// IMA requires this call to happen inside the viewer's play gesture.
displayContainer.initialize();
const request=new ima.AdsRequest();
request.adTagUrl="https://youradexchange.com/video/select.php?r=12511578";
request.linearAdSlotWidth=Math.max(1,player.clientWidth);
request.linearAdSlotHeight=Math.max(1,player.clientHeight);
request.nonLinearAdSlotWidth=Math.max(1,player.clientWidth);
request.nonLinearAdSlotHeight=Math.max(1,Math.round(player.clientHeight/3));
loader.requestAds(request);
timeout=setTimeout(()=>failOpen(new Error("The ad server did not respond in time.")),15000);
}catch(error){failOpen(error);}
};
player.addEventListener("play",requestAdOnPlay,{once:true});
player.addEventListener("ended",()=>{try{loader.contentComplete();}catch{}},{once:true});
// Controls become available only after the pre-roll handler is ready.
player.controls=true;
player.setAttribute("controls","");

player.__thovidAdCleanup=()=>{
if(disposed)return;
// Invalidate callbacks before tearing down IMA. Never resume the
// content player after the viewer has navigated away.
disposed=true;
resumed=true;
clearAdTimeout();
player.removeEventListener("play",requestAdOnPlay);
try{player.pause();}catch{}
// IMA may create its own ad media element inside the overlay.
// Pause and detach every such element before destroying the manager.
try{
adContainer.querySelectorAll("video,audio").forEach(media=>{
try{media.pause();media.removeAttribute("src");media.load();}catch{}
});
}catch{}
try{manager?.stop();}catch{}
try{manager?.destroy();}catch{}
manager=null;
try{loader.destroy();}catch{}
try{adContainer.replaceChildren();adContainer.remove();}catch{}
};
}catch(error){
// The video is never dependent on the ad SDK being available.
console.warn("ThoVid IMA unavailable; playing the video without an ad:",error.message);
player.controls=true;
player.setAttribute("controls","");
}
}

async function findLowHost(tickets,premium){
return Promise.race([Promise.any(UPLOAD_SERVERS.map(async server=>{
if((!premium||tickets[new URL(server).origin])&&(await tvProbe(server))?.live240p)return server;
throw Error("Unavailable");
})).catch(()=>null),thovidSleep(2200).then(()=>null)]);
}
async function tvPlaybackHost(video,tickets){
 if(!video.driveFileId)return null
 if(!video.premiumOnly){
 const preferred=tvRead("play:"+video.driveFileId,null);
 if(UPLOAD_SERVERS.includes(preferred))return preferred;
 const warm=tvRead("lastVideoHost",null);
 if(warm&&Date.now()-warm.at<120000&&UPLOAD_SERVERS.includes(warm.host))return warm.host;
 }
 const ready=UPLOAD_SERVERS.filter(host=>!video.premiumOnly||tickets[host]).map(async host=>{
 const health=await tvProbe(host)
 if(!health||health.googleDriveConfigured===false)throw Error("Unavailable")
 return host
 })
 return Promise.race([Promise.any(ready).catch(()=>null),thovidSleep(1800).then(()=>null)])
}
function createPlayer(video,premiumStreamTickets={},lowHost=null,readyHost=null) {
const fileId = String(video?.driveFileId || "").trim();

const player = document.createElement("video");
player.id = "video-player";
if(fileId&&!video.premiumOnly&&!video.private&&!["private","unlisted"].includes(video.visibility))player.crossOrigin="anonymous";
player.controls = true;
player.playsInline = true;
player.preload = "metadata";

if (!fileId) {
if (video?.videoUrl) {
player.src = video.videoUrl;
}
return player;
}

const availableServers = UPLOAD_SERVERS;
const originalServer = String(video.serverBase || "").replace(/\/+$/, "");
const originalVideoUrl = String(video.videoUrl || "").trim();
const serverCandidates = [];
const seenStreamUrls = new Set();
const addCandidate = (name, url) => {
if (!url || seenStreamUrls.has(url)) return;
let finalUrl=url;
const parsed=new URL(finalUrl,location.href);
const premiumStreamTicket=premiumStreamTickets && typeof premiumStreamTickets==="object"
? premiumStreamTickets[parsed.origin]
: "";
if(premiumStreamTicket){
parsed.searchParams.set("ticket",premiumStreamTicket);
finalUrl=parsed.toString();
}
if(seenStreamUrls.has(finalUrl))return;
seenStreamUrls.add(finalUrl);
serverCandidates.push({ name, url:finalUrl });
};


if(lowHost){
addCandidate("Data Saver",lowHost+"/stream-low/"+encodeURIComponent(fileId));
player.preload="none";
}
if(readyHost)addCandidate("Available server",readyHost+"/stream/"+encodeURIComponent(fileId));
if(video.premiumOnly===true){
// Premium playback tries every configured host, but each host receives
// its own signed ticket. Never send one server's ticket to another host.
availableServers.forEach((server,index)=>{
addCandidate("Premium stream server "+(index+1),server+"/stream/"+encodeURIComponent(fileId));
});
}else{

addCandidate("saved video URL", originalVideoUrl);
if (originalServer) {
addCandidate("original upload server", originalServer + "/stream/" + encodeURIComponent(fileId));
}
availableServers.forEach((server, index) => {
addCandidate("stream server " + (index + 1), server + "/stream/" + encodeURIComponent(fileId));
});
}

const serverOrder = serverCandidates;
if(!video.premiumOnly)player.addEventListener("loadeddata",()=>{
const url=new URL(player.currentSrc||player.src,location.href);
if(UPLOAD_SERVERS.includes(url.origin)&&url.pathname.startsWith("/stream/")){tvSave("play:"+fileId,url.origin);tvSave("lastVideoHost",{host:url.origin,at:Date.now()})}
});

let currentServerIndex = 0;
let switching = false;
let failed = false;
let switchTimer = null;
let frameTimer = null;
let switchVersion = 0;
let hasDecodedFrame = false;

function makeUrl(candidate) {
return candidate.url;
}

function clearTimers() {
if (switchTimer) {
clearTimeout(switchTimer);
switchTimer = null;
}

if (frameTimer) {
clearTimeout(frameTimer);
frameTimer = null;
}
}

function showFailure() {
if (failed) return;

failed = true;
clearInterval(watchdog);
clearTimers();

console.warn("All playback sources failed.");

player.dispatchEvent(
new CustomEvent("thovid-stream-failed")
);
}

function checkVideoFrames() {
if (failed || switching || hasDecodedFrame) return;

if (typeof player.requestVideoFrameCallback === "function") {
const version = switchVersion;

player.requestVideoFrameCallback(() => {
if (version !== switchVersion || failed) return;

hasDecodedFrame = true;
clearTimers();

console.log("ThoVid: video frame successfully decoded.");
});
}

frameTimer = setTimeout(() => {
frameTimer = null;

if (
failed ||
switching ||
hasDecodedFrame
) return;

if (
player.videoWidth > 0 &&
player.videoHeight > 0 &&
player.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA
) {
hasDecodedFrame = true;
clearTimers();
return;
}

console.warn(
"ThoVid: video has not produced a decoded frame.",
{
server: serverOrder[currentServerIndex]?.name,

width: player.videoWidth,
height: player.videoHeight,
readyState: player.readyState
}
);

tryNextServer();
}, 10000);
}

let lastRetryIndex=-1,lastRetryTime=0;
function tryNextServer(restart=false) {
if (switching || failed) return;

clearTimers();

const oldTime=restart?0:player.currentTime||player.tvPosition||0;
// Retry the working range source once. This also handles a single healthy host.
const retry=!restart&&hasDecodedFrame&&oldTime>0&&!player.tvLow()&&
(currentServerIndex!==lastRetryIndex||oldTime>=lastRetryTime+60);
if(retry){
lastRetryIndex=currentServerIndex;
lastRetryTime=oldTime;
}else if(currentServerIndex>=serverOrder.length-1){
showFailure();
return;
}
const wasPlaying=restart||!player.paused||player.tvPlaying===true;player.tvPlaying=wasPlaying;player.tvPosition=oldTime;

const nextServerIndex = retry ? currentServerIndex : currentServerIndex + 1;
const nextServer = serverOrder[nextServerIndex];

switching = true;
hasDecodedFrame = false;

const thisSwitch = ++switchVersion;

currentServerIndex = nextServerIndex;
lastMove=Date.now();
player.preload="metadata";
player.dispatchEvent(new Event("qualitychange"));

console.warn(
retry?"ThoVid: reconnecting to stream":"ThoVid: trying backup server",
nextServer.name,
);

const cleanup = () => {
player.removeEventListener("loadedmetadata", onMetadata);
player.removeEventListener("error", onError);

if (switchTimer) {
clearTimeout(switchTimer);
switchTimer = null;
}
};

const onMetadata = () => {
if (thisSwitch !== switchVersion) return;

cleanup();

try {
if (
oldTime > 0 &&
Number.isFinite(player.duration) &&
oldTime < player.duration
) {
player.currentTime = oldTime;
}
} catch (error) {
console.warn(
"Could not restore playback position:",
error
);
}

switching = false;
lastMove=Date.now();
if(wasPlaying)checkVideoFrames();

if (wasPlaying) {
player.play().catch(error => {
console.warn(
"Playback requires user interaction:",
error.message
);
});
}
};

const onError = () => {
if (thisSwitch !== switchVersion) return;

cleanup();
switching = false;

console.warn(
"ThoVid: backup server failed:",
nextServer.name,

{
mediaErrorCode: player.error?.code || null,
mediaErrorMessage: player.error?.message || "",

networkState: player.networkState,
readyState: player.readyState
}
);

tryNextServer();
};

player.addEventListener("loadedmetadata", onMetadata);
player.addEventListener("error", onError);

switchTimer = setTimeout(() => {
if (thisSwitch !== switchVersion) return;

cleanup();
switching = false;

console.warn(
"ThoVid: backup server timed out:",
nextServer.name,

);

tryNextServer();
}, 12000);

player.src = makeUrl(nextServer);
player.load();
}

player.addEventListener("error", () => {
if (switching || failed) return;

console.error(
"ThoVid playback error:",
{
error: player.error,
code: player.error?.code,
message: player.error?.message || "",

networkState: player.networkState,
readyState: player.readyState
}
);

tryNextServer();
});

player.addEventListener("play",()=>{if(!switching&&!failed&&!hasDecodedFrame){clearTimers();checkVideoFrames()}});
player.addEventListener("loadedmetadata", () => {
if (!player.paused && !switching && !failed) {
checkVideoFrames();
}
});

player.addEventListener("loadeddata", () => {
if (
player.videoWidth > 0 &&
player.videoHeight > 0
) {
hasDecodedFrame = true;
clearTimers();
}
});

player.addEventListener("playing", () => {
if (
player.videoWidth > 0 &&
player.videoHeight > 0
) {
hasDecodedFrame = true;
clearTimers();
}
});

let lastMove=Date.now(),lastTime=0;
const watchdog=setInterval(()=>{
if(!player.isConnected){player.tvDispose();return}
if(switching||player.paused||player.ended||document.hidden||navigator.onLine===false||player.currentTime!==lastTime){
lastTime=player.currentTime;lastMove=Date.now();return;
}
if(Date.now()-lastMove>=12000){lastMove=Date.now();tryNextServer()}
},2000);
player.tvLow=()=>serverOrder[currentServerIndex]?.name==="Data Saver";
player.tvOriginal=()=>{if(player.tvLow())tryNextServer()};
player.tvStartLow=async()=>{
if(failed||switching)return;
const host=await findLowHost(premiumStreamTickets,video.premiumOnly);
if(failed||switching||!player.isConnected)return;
if(!host)return showMessage("No server is available for 240p right now. Original quality is still available.");
const url=host+"/stream-low/"+encodeURIComponent(fileId);
const originals=serverOrder.filter(c=>c.name!=="Data Saver");
seenStreamUrls.clear();
serverOrder.length=0;
addCandidate("Data Saver",url);
serverOrder.push(...originals);
currentServerIndex=-1;
tryNextServer(true);
};
player.addEventListener("seeking",()=>{lastMove=Date.now();if(player.tvLow()&&player.currentTime>0&&!switching)tryNextServer()});
player.addEventListener("play",()=>{lastMove=Date.now();player.tvPlaying=true});
player.src=makeUrl(serverOrder[0]);
player.addEventListener("timeupdate",()=>{if(!switching&&player.currentTime>0)player.tvPosition=player.currentTime});
player.addEventListener("playing",()=>player.tvPlaying=true);
player.addEventListener("pause",()=>{if(!switching&&!player.error){player.tvPlaying=false;clearTimers()}});
player.tvDispose=()=>{failed=true;switchVersion++;clearTimers();clearInterval(watchdog)};

return player;
}

async function openVideo(video,key,skipContentWarning=false){
window.thovidClosePanels?.();
if(!video||!key)return;

// Capture the search context only when entering a video from another page.
// Do not overwrite it when the content-warning confirmation re-enters here.
if($("video-view").style.display!=="block"){
videoReturnToSearch =
$("search-area").style.display!=="none" &&
$("search-back-btn").style.display!=="none" &&
$("search-results").children.length>0;
}

const feed=video[tvFeedStep];
const token=++videoPageToken;

try{
const snap=feed?.snapshot||await get(ref(db,"videos/"+key));

if(token!==videoPageToken)return;

if(!snap.exists()){
return showSiteBox(
"Video Unavailable",
"This video no longer exists.",
[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]
)
}

video=snap.val()
}catch(e){
if(token===videoPageToken){
showMessage("Could not load video: "+e.message)
}
return
}

if(!video.premiere&&video.scheduledAt&&Number(video.scheduledAt)>Date.now()&&video.ownerId!==currentUser?.uid){
return showMessage("This video has not been published yet.");
}

if(
video.terminated||
(video.banned&&banIsActive(video.ban))
){
if(currentUser&&video.ownerId===currentUser.uid){
showBanPage(
"video",
video.ban?.reason||
video.terminationReason
)
}else{
showSiteBox(
"Video Unavailable",
"This video is not currently available.",
[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]
)
}

return
}

if(video.premiumOnly===true && !video.driveFileId){
return showSiteBox("Premium video unavailable","This Premium video is missing its secure media file ID. The owner needs to re-upload it.",[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]);
}

if(video.premiumOnly===true && video.ownerId!==currentUser?.uid){
if(!currentUser){
return showSiteBox("Premium users only","Sign in with an active ThoVid Premium account to watch this video.",[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]);
}
const activePremium=await refreshPremiumStatus();
if(!activePremium){
return showSiteBox("Premium users only","This video is available to active ThoVid Premium members only.",[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]);
}
}

if(!video.driveFileId&&!video.videoUrl){
return showSiteBox(
"Video Unavailable",
"This video does not have a playable video source.",
[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]
)
}

const warnings=String(video.contentWarning||"")
.split(",")
.map(x=>x.trim())
.filter(Boolean);
const moderationMessage=String(video.moderationMessage||"").trim();

if((warnings.length||moderationMessage)&&!skipContentWarning){

const labels={
language:"strong language or swearing",
violence:"violence",
disturbing:"disturbing content",
sexual:"sexual references",
dangerous:"dangerous activities",
hate:"hateful content",
misinformation:"misleading information",
other:"other content"
};

const readable=warnings.map(x=>labels[x]||x);

const warningText=
(warnings.length?"This video may contain "+readable.join(", ")+".":"This video has a moderation notice.")+
(moderationMessage?"\\n\\nModerator message: "+moderationMessage:"")+
"\\n\\nPlease make sure you are comfortable with this content before continuing.";

return showSiteBox(
"Content Warning",
warningText,
[
{
text:"Okay",
action:closeSiteBox
},
{
text:"I understand and want to continue",
className:"site-box-primary",
action:async()=>{
closeSiteBox();

if(token!==videoPageToken)return;

await openVideo(feed?{shortStep:true,[tvFeedStep]:feed}:video,key,true)
}
}
]
)
}

if(video.premiere&&video.scheduledAt>Date.now())return tvPremiere(video,key,token);
let premiumStreamTickets={};
if(video.premiumOnly===true && video.driveFileId){
try{
if(!currentUser)throw new Error("Sign in is required for Premium playback.");
const idToken=await currentUser.getIdToken();
const ticketErrors=[];
for(const server of UPLOAD_SERVERS){
try{
const ticketResponse=await fetch(server+"/premium/stream-ticket",{
method:"POST",
headers:{"Authorization":"Bearer "+idToken,"Content-Type":"application/json"},
body:JSON.stringify({fileId:String(video.driveFileId)}),
cache:"no-store"
});
const ticketData=await ticketResponse.json().catch(()=>({}));
if(ticketResponse.ok&&ticketData.ticket){
premiumStreamTickets[new URL(server).origin]=ticketData.ticket;
console.log("ThoVid Premium: stream authorization ready on",server);
}else{
ticketErrors.push(server+": "+(ticketData.error||"HTTP "+ticketResponse.status));
}
}catch(ticketError){ticketErrors.push(server+": "+ticketError.message);}
}
if(!Object.keys(premiumStreamTickets).length){
throw new Error("No Premium server could authorize playback. "+ticketErrors.join("; "));
}
if(ticketErrors.length)console.warn("Some Premium servers could not issue stream tickets:",ticketErrors);
}catch(ticketError){
return showMessage("Premium playback could not be authorized: "+ticketError.message);
}
}

markWatchedChannel(video.channelId);
rememberVideoForRecommendations(video,key);

cleanupVideo();

closeProfileMenu();
// Category/Explore is a fixed overlay above the video player. Hide it before
// showing the player, otherwise the URL changes but the video stays covered.
const explorePage=$("explore-view");
if(explorePage)explorePage.style.display="none";
$("app").style.display="none";
$("channel-view").style.display="none";
$("video-view").style.display="block";
tvTop("video-view");

$("video-content").innerHTML="";

const heading=document.createElement("h2");
heading.textContent=video.title||"Untitled";

$("video-content").appendChild(heading);

if(video.madeForKids){
const kidsInfo=document.createElement("div");
kidsInfo.className="video-uploaded-date";
kidsInfo.style.margin="0 0 10px";
kidsInfo.textContent="This video is made for kids.";
$("video-content").appendChild(kidsInfo);
}

let lowHost=null;
const net=navigator.connection
const autoLow=net&&(net.saveData||["slow-2g","2g"].includes(net.effectiveType)||net.downlink>0&&net.downlink<1.6)
if(video.driveFileId&&(!tvShortCandidate(video)||tvShortWasRejected(key,video)||tvShortTime().used>=600000)&&(tvRead("saver",false)||autoLow)){
let resume=false;
try{resume=JSON.parse(localStorage.getItem("thovid_continue_"+(currentUser?.uid||"guest"))||"{}")[key]?.time>5}catch{}
if(!resume)lowHost=await findLowHost(premiumStreamTickets,video.premiumOnly);
if(token!==videoPageToken||!heading.isConnected||$("video-view").style.display!=="block")return;
}
if(tvShortWasRejected(key,video))video.isShort=false;
const readyHost=await tvPlaybackHost(video,premiumStreamTickets)
if(token!==videoPageToken||!heading.isConnected||$("video-view").style.display!=="block")return
const player=createPlayer(video,premiumStreamTickets,lowHost,readyHost);
tvPinned=video.pinnedCommentId||"";
const premiumCheck=currentUser&&!premiumStatusKnown?refreshPremiumStatus():null;
currentWatchTrackerCleanup=startVideoWatchTracking(player,key);

const loadError = document.createElement("div");

loadError.hidden = true;
loadError.setAttribute("role", "status");
loadError.style.padding = "12px";
loadError.style.border = "1px solid #ccc";
loadError.style.marginTop = "8px";

loadError.textContent =
"This video couldn't be loaded. The video server may be unavailable or blocking this site's request (CORS). Try again later. If this keeps happening, the streaming server must allow this site's origin.";

player.addEventListener("thovid-stream-failed", () => {
loadError.hidden = false;
});

player.addEventListener("playing", () => {
loadError.hidden = true;
});

player.autoplay = false;
player.pause();

const playerWrap = document.createElement("div");
playerWrap.className = "thovid-ad-player-wrap";
playerWrap.appendChild(player);


// Critical: attach the player wrapper to the video page. Without this,
// the video element exists in memory but is never rendered in the document.
$("video-content").appendChild(playerWrap);
$("video-content").append(loadError);
loadError.append(tvButton("Retry playback",()=>openVideo(video,key,true)));

tvEndScreen(player,video,key);tvCommentOwner=video.ownerId||"";

// Use the browser's built-in video controls. These provide the native
// fullscreen control without adding a second, separate fullscreen button.
player.controls = true;
player.setAttribute("controls", "");

player.pause();
player.controls = true;
player.setAttribute("controls", "");


let viewCountedThisPlayback = false;
let countingView = false;
let viewCountAttemptedThisPlayback = false;
let watchedSeconds = 0;
let lastPlaybackTime = Number(player.currentTime) || 0;
let firstViewPending = !hasViewedVideo(key);
let playbackHasEnded = false;

function isThisVideoActive() {
return (
token === videoPageToken &&
player.isConnected &&
document.getElementById("video-player") === player &&
$("video-view").style.display === "block"
);
}

async function countThisPlaybackView() {
if (
viewCountedThisPlayback ||
viewCountAttemptedThisPlayback ||
countingView ||
!isThisVideoActive()
) return;

// One attempt per playback. A denied transaction must not be retried
// dozens of times by the media timeupdate event.
viewCountAttemptedThisPlayback = true;
countingView = true;
try {
const result = await addVideoView(key, video);
if (result.counted) {
// Persist the successful count even if the viewer navigated away
// while Firebase was completing the transaction.
markVideoViewed(key);
firstViewPending = false;
viewCountedThisPlayback = true;
if (isThisVideoActive()) {
const countNode = document.querySelector("[data-video-view-count]");
if (countNode) countNode.textContent = Number(result.views).toLocaleString();
}
}
} catch (error) {
// Keep the failure visible in the page, but avoid flooding the
// browser console with repeated permission_denied messages.
if (isThisVideoActive()) {
const node=$("video-content").querySelector("[data-video-view-count]");
if(node)node.title="View could not be saved. Please try again later.";
}
} finally {
countingView = false;
}
}

// Count the first view when playback advances. Once a view
// has been saved, each subsequent play-through counts only at the ended event.
player.addEventListener("timeupdate", () => {
if (viewCountedThisPlayback || countingView || player.paused || !isThisVideoActive()) {
lastPlaybackTime = Number(player.currentTime) || 0;
return;
}

const currentTime = Number(player.currentTime) || 0;
const difference = currentTime - lastPlaybackTime;
// Ignore seeks and large timer jumps; tolerate normal browser timeupdate gaps.
if (difference > 0 && difference <= 3) watchedSeconds += difference;
lastPlaybackTime = currentTime;

if (firstViewPending && watchedSeconds > 0 && !player.seeking) {
void countThisPlaybackView();
}
});

player.addEventListener("ended", () => {
playbackHasEnded = true;
// Also count very short first-time videos that end before 2 seconds.
// For every later playback, the full video must reach its natural end.
if (!viewCountedThisPlayback && (firstViewPending || watchedSeconds>=player.duration*.9-0.3)) {
void countThisPlaybackView();
}
});

player.addEventListener("seeking", () => {
lastPlaybackTime = Number(player.currentTime) || 0;
});
player.addEventListener("pause", () => {
lastPlaybackTime = Number(player.currentTime) || 0;
});
player.addEventListener("play", () => {
// A new play after an ended event is a replay and gets its own completion count.
if (playbackHasEnded) {
playbackHasEnded = false;
viewCountedThisPlayback = false;
viewCountAttemptedThisPlayback = false;
watchedSeconds = 0;
}
lastPlaybackTime = Number(player.currentTime) || 0;
});


const card=document.createElement("div");

card.id="video-channel-card";
card.className="video-channel-card";
card.style.display="none";

card.innerHTML=
'<img id="video-channel-pic" class="video-channel-pic" src="'+
NO_PROFILE+
'"><div><div id="video-channel-name" class="video-channel-name">Loading channel...</div><div id="video-channel-owner" class="video-channel-owner"></div></div>';

$("video-content").appendChild(card);

const p=document.createElement("p");
p.textContent=video.description||"";

$("video-content").appendChild(p);
const chapters=createVideoChapters(video.description,player);
if(chapters)$("video-content").appendChild(chapters);

const actions=document.createElement("div");
actions.className="video-actions";

actions.innerHTML=
'<button id="like-video-btn">Like</button>'+
'<span id="video-like-count">Likes '+
Number(video.likes||0)+
'</span>'+
'<button id="dislike-video-btn">Dislike</button>'+
'<span id="video-dislike-count">Dislikes '+
Number(video.dislikes||0)+
'</span>'+
'<button id="favorite-video-btn">Favorite</button>'+
'<span id="video-favorite-count">Favorites '+
Number(video.favorites||0)+
'</span>'+
'<button id="report-video-btn">Report</button>';


$("video-content").appendChild(actions);
// Keep the owner channel card directly below the Like/Dislike/Follow action row.
actions.insertAdjacentElement("afterend",card);

const uploadedDate=document.createElement("div");
uploadedDate.id="video-uploaded-date";
uploadedDate.className="video-uploaded-date";
uploadedDate.textContent=formatUploadedDate(video.uploaded);

$("video-content").appendChild(uploadedDate);
const comments=document.createElement("div");


comments.id="comments-section";

comments.innerHTML=
'<h2>Comments <span id="comments-count">(0)</span></h2>'+
'<label for="comments-sort" style="font-size:13px">Sort: </label><select id="comments-sort"><option value="newest">Newest</option><option value="top">Top</option></select>'+
'<div id="comment-input-area"></div>'+
'<div id="comments-list"><p class="empty">Loading comments...</p></div>';

$("video-content").appendChild(comments);
$("comments-sort")?.addEventListener("change",event=>{currentCommentSort=event.target.value==="top"?"top":"newest";loadComments(key);});

// Keep the player and its details on the left, with recommendations beside it.
const videoContent=$("video-content");
const pageLayout=document.createElement("div");
pageLayout.className="video-page-layout";
const mainColumn=document.createElement("div");
mainColumn.className="video-main-column";
const recommendationColumn=document.createElement("aside");
recommendationColumn.className="video-recommendation-column";
recommendationColumn.innerHTML='<h2>Recommended</h2><div class="video-recommendation-list"><p class="empty">Loading recommendations...</p></div>';
while(videoContent.firstChild)mainColumn.appendChild(videoContent.firstChild);
// Links open a normal watch page after the daily Shorts allowance.
const short=tvShortCandidate(video)&&(Boolean(feed)||tvShortTime().used<600000);
document.body.classList.toggle("watching-short",short);
if(document.body.dataset.page==="watch"||short){
$("user-area").style.display=currentUser?"flex":"none";
$("main-navigation").style.display="flex";
$("masthead-bar-contents").style.display="flex";
$("nav-channels").style.display="inline-block";
$("nav-channels").removeAttribute("aria-hidden");$("nav-channels").tabIndex=0;
}
videoContent.classList.toggle("tv-short",short);
if(short){
player.dataset.shortKey=key;
tvShortPlayer(player,video,key,mainColumn,heading,p,playerWrap,actions);
// Actual metadata is checked below, before controls, ads or autoplay start.
}else{
const count=tvNode("span",Number(video.views||0).toLocaleString());
count.dataset.videoViewCount="";
uploadedDate.prepend(count," views · ");
}
pageLayout.append(mainColumn,recommendationColumn);
videoContent.appendChild(pageLayout);
player.controls=false;
if(short){
let rejected=false,verified=false;
const guard=()=>{if(!verified||rejected)player.pause()};
player.addEventListener("play",guard);
const reject=invalid=>{
if(rejected||token!==videoPageToken)return;
rejected=true;player.pause();player.controls=false;
if(invalid)tvRejectShort(key,video);
if(feed){
player.hidden=true;
const remaining=feed.ids.filter(id=>id!==key);
tvRememberShorts(remaining);
void tvAdvance(feed.ids,key,feed.step,feed.previous,new Set([key]),feed.refreshed);
}else if(invalid){
void openVideo({},key,true);
}else{
player.removeEventListener("play",guard);
loadError.hidden=false;loadError.textContent="This Short could not be checked. Please try again.";
loadError.append(tvButton("Retry",()=>openVideo({},key,true)));
}
};
const start=tvNode("button","Tap to load");
start.className="short-start";start.type="button";start.hidden=true;
playerWrap.append(start);
const hint=setTimeout(()=>{if(player.readyState<1)start.hidden=false},2400);
start.onclick=()=>{player.muted=true;player.load();start.hidden=true};
const actual=await tvAwaitShortMetadata(player,token);
clearTimeout(hint);start.remove();
if(token!==videoPageToken||tvShortTime().used>=600000)return;
if(actual!=="valid"){reject(actual==="invalid");return}
verified=true;
// A backup source can change metadata after initial playback.
const recheck=()=>{
if(player.readyState>=1&&tvActualShort(player)==="invalid")reject(true);
};
player.addEventListener("durationchange",recheck);
player.addEventListener("loadedmetadata",recheck);
player.addEventListener("resize",recheck);
if(tvShortTime().used>=600000)return;
}
if(premiumCheck)await Promise.race([premiumCheck,thovidSleep(1800)]);
if(token!==videoPageToken)return;
const allowed=!isPremium&&(!currentUser||premiumStatusKnown);
let deadline;
const adStarted=await Promise.race([setupThoVidPreRoll(player,token,allowed,key),new Promise(resolve=>{deadline=setTimeout(()=>{player.tvAdExpired=true;resolve(false)},3500)})]);
clearTimeout(deadline);
if(token!==videoPageToken)return;
player.controls=true;
if(short&&!player.hidden&&tvShortTime().used<600000&&!adStarted&&!window.thovidPartyActive?.()){
void tvPlayInline(player).then(()=>{
if(!player.isConnected||!player.paused||player.hidden)return;
const play=tvButton("Tap to play",()=>tvPlayInline(player));
play.className="short-start";playerWrap.append(play);
player.addEventListener("playing",()=>play.remove(),{once:true});
});
}

(async()=>{
if(short)return;
const list=recommendationColumn.querySelector(".video-recommendation-list");
try{
const [allSnap,channelsSnap]=await Promise.all([
tvCatalog().then(v=>({val:()=>v})),
tvChannels()
]);
if(token!==videoPageToken)return;

const all=allSnap.val()||{};
const channels=channelsSnap.val()||{};
const safeSearch=await isSafeSearchEnabled();
if(token!==videoPageToken)return;

const promoted=(!isPremium&&(!currentUser||premiumStatusKnown))?(await getThoVidActiveAds(all,channels).catch(()=>[])).filter(ad=>ad.videoId!==key&&!(safeSearch&&videoHasModerationWarning(all[ad.videoId]))).slice(0,1):[];
const choices=buildRecommendedVideoList(all,channels,{
currentVideo:video,
currentId:key,
safeSearch
}).filter(row=>!promoted.some(ad=>ad.videoId===row.id)).slice(0,16);
if(token!==videoPageToken)return;
list.innerHTML="";
for(const ad of promoted){
const item=createThoVidAdCard(all[ad.videoId],ad.videoId);
item.classList.add("video-recommendation-item");list.append(item);
}
if(!choices.length&&!promoted.length){
list.innerHTML='<p class="empty">No other videos to recommend yet.</p>';
return;
}

choices.forEach(({id,video:recommended})=>{
const item=createVideoElement(recommended,id);
item.classList.add("video-recommendation-item");
list.appendChild(item);
});
}catch(e){
if(token!==videoPageToken)return;
list.innerHTML='<p class="empty">Recommendations could not be loaded.</p>';
console.warn("Recommendations:",e);
}
})();

loadVideoChannel(video.channelId,token);
void window.renderVideoCollaborationChannels(video,token,key).catch(error=>console.warn("Channel controls:",error));
if(video.madeForKids||video.commentsDisabled){
comments.innerHTML='<h2>Comments</h2><p class="empty">Comments are turned off for this video.</p>';
}else{
setupCommentBox(key);
}

$("like-video-btn").onclick=()=>likeVideo(key);
$("dislike-video-btn").onclick=()=>dislikeVideo(key);
$("favorite-video-btn").onclick=()=>toggleFavoriteVideo(key);
$("report-video-btn").onclick=()=>reportVideo(key);

let lastVideoCollaborationSignature=JSON.stringify(getVideoCollaboratorIds(video));
currentVideoUnsubscribe=onValue(
ref(db,"videos/"+key),
snap=>{
if(token!==videoPageToken)return;

if(!snap.exists()){
cleanupVideo();

$("video-view").style.display="none";
$("video-content").innerHTML="";
$("app").style.display="block";

showMessage("This video was deleted.");
return
}

const v=snap.val();
if((v.pinnedCommentId||"")!==tvPinned){
tvPinned=v.pinnedCommentId||"";
if(!v.commentsDisabled&&!v.madeForKids)loadComments(key);
}
const viewsNode=$("video-content").querySelector("[data-video-view-count]");
if(viewsNode)viewsNode.textContent=Number(v.views||0).toLocaleString();
const nextCollaborationSignature=JSON.stringify(getVideoCollaboratorIds(v));
if(nextCollaborationSignature!==lastVideoCollaborationSignature){
lastVideoCollaborationSignature=nextCollaborationSignature;
void window.renderVideoCollaborationChannels(v,token,key).catch(error=>console.warn("Channel controls:",error));
}

if(
v.terminated||
(v.banned&&banIsActive(v.ban))
){
cleanupVideo();

if(currentUser&&v.ownerId===currentUser.uid){
showBanPage(
"video",
v.ban?.reason||
v.terminationReason||
"Content moderation"
)
}else{
$("video-view").style.display="none";
$("video-content").innerHTML="";
$("app").style.display="block";

showMessage("This video is no longer available.")
}

return
}

$("video-like-count").textContent=
"Likes "+Number(v.likes||0);

$("video-dislike-count").textContent=
"Dislikes "+Number(v.dislikes||0);

$("video-favorite-count").textContent=
"Favorites "+Number(v.favorites||0);

if(currentUser){
$("like-video-btn").textContent=
v.likedBy?.[currentUser.uid]
?"Unlike"
:"Like";

$("dislike-video-btn").textContent=
v.dislikedBy?.[currentUser.uid]
?"Undislike"
:"Dislike";

$("favorite-video-btn").textContent=
v.favoriteBy?.[currentUser.uid]
?"Unfavorite"
:"Favorite";
}
}
);

if(!video.madeForKids&&!video.commentsDisabled)loadComments(key)
}


async function toggleFavoriteVideo(key){
if(!currentUser){
return showMessage("Log in to favorite videos.")
}

try{
await runTransaction(
ref(db,"videos/"+key),
v=>{
if(!v)return v;

v.favoriteBy=v.favoriteBy||{};
v.favorites=Number(v.favorites||0);

const uid=currentUser.uid;

if(v.favoriteBy[uid]){
delete v.favoriteBy[uid];
v.favorites=Math.max(0,v.favorites-1);
}else{
v.favoriteBy[uid]=true;
v.favorites++;
}

return v
}
);

}catch(e){
showMessage("Could not update favorite: "+e.message)
}
}

async function likeVideo(key) {
if (!currentUser) {
return showMessage("Log in to like.");
}

try {
const likeResult = await runTransaction(
ref(db, "videos/" + key),
v => {
if (!v) return v;

v.likedBy = v.likedBy || {};
v.dislikedBy = v.dislikedBy || {};
v.likes = Number(v.likes || 0);
v.dislikes = Number(v.dislikes || 0);

const uid = currentUser.uid;
const liked = !!v.likedBy[uid];
const disliked = !!v.dislikedBy[uid];

if (liked) {
v.likes = Math.max(0, v.likes - 1);
delete v.likedBy[uid];
} else {
if (disliked) {
v.dislikes = Math.max(0, v.dislikes - 1);
delete v.dislikedBy[uid];
}

v.likes++;
v.likedBy[uid] = true;
}

return v;
}
);

if (
likeResult.committed &&
likeResult.snapshot.exists()
) {
const likedVideo = likeResult.snapshot.val() || {};

if (
likedVideo.likedBy?.[currentUser.uid] &&
likedVideo.ownerId !== currentUser.uid
) {
await createNotification(likedVideo.ownerId, {
title: "New like",
message:
(currentUser.email || "Someone") +
" liked your video: " +
(likedVideo.title || "Untitled"),
type: "like",
videoId: key
});
}
}
} catch (e) {
showMessage("Could not like: " + e.message);
}
}


async function dislikeVideo(key){
if(!currentUser){
return showMessage("Log in to dislike.")
}

try{
await runTransaction(
ref(db,"videos/"+key),
v=>{
if(!v)return v;

v.likedBy=v.likedBy||{};
v.dislikedBy=v.dislikedBy||{};
v.likes=Number(v.likes||0);
v.dislikes=Number(v.dislikes||0);

const uid=currentUser.uid;

const liked=!!v.likedBy[uid];
const disliked=!!v.dislikedBy[uid];

if(disliked){
v.dislikes=Math.max(0,v.dislikes-1);
delete v.dislikedBy[uid]
}else{
if(liked){
v.likes=Math.max(0,v.likes-1);
delete v.likedBy[uid]
}

v.dislikes++;
v.dislikedBy[uid]=true
}

return v
}
)
}catch(e){
showMessage("Could not dislike: "+e.message)
}
}

async function setupCommentBox(videoId){
const area=$("comment-input-area");

if(!area)return;

area.innerHTML="";

if(!currentUser){
const m=document.createElement("div");
m.className="login-comment";
m.textContent=
"Log in and create a channel to comment or reply.";

area.appendChild(m);
return
}

if(!(await findMyChannels()).length){
const m=document.createElement("div");
m.className="login-comment";
m.textContent=
"You need a channel before you can comment.";

const b=document.createElement("button");
b.textContent="Create Channel";
b.className="site-box-primary";
b.onclick=createChannel;

m.appendChild(b);
area.appendChild(m);

return
}

const input=document.createElement("textarea");
input.id="comment-input";
input.placeholder="Write a comment...";

const btn=document.createElement("button");
btn.id="post-comment-btn";
btn.className="site-box-primary";
btn.textContent="Comment";
btn.onclick=()=>postComment(videoId);

input.addEventListener("keydown",e=>{
if(e.key==="Enter"&&(e.ctrlKey||e.metaKey)){
e.preventDefault();
btn.click()
}
});

const file=tvNode("input");file.type="file";file.id="tv-file";file.accept="image/jpeg,image/webp,image/png,image/gif";file.title="Attach an image or GIF (up to 3 MB, first 8 seconds)";
input.placeholder="Comment or mention @username";
const attachmentRow=tvNode("div");attachmentRow.className="tv-comment-attachment";
const choose=tvNode("button","Upload image or GIF");choose.type="button";choose.onclick=()=>file.click();
const filename=tvNode("span","No file chosen");filename.setAttribute("aria-live","polite");
file.className="tv-comment-file-native";file.tabIndex=-1;file.setAttribute("aria-label","Choose comment attachment");
file.addEventListener("change",()=>{filename.textContent=file.files?.[0]?.name||"No file chosen";});
const clear=tvNode("button","Remove");clear.type="button";clear.onclick=()=>{file.value="";filename.textContent="No file chosen";};
attachmentRow.append(file,choose,filename,clear);area.append(input,attachmentRow,btn);
}

function loadComments(videoId,limit=tvRead("saver",false)?5:12){
if(currentCommentsUnsubscribe){
currentCommentsUnsubscribe()
}

let revision=0;
const stop=onValue(
query(ref(db,"videoComments/"+videoId),limitToLast(limit)),
async snap=>{
const active=++revision;
const list=$("comments-list");
const count=$("comments-count");

if(!list||!count)return;

const data=snap.val()||{};
const pin=tvPinned;
const more=Object.keys(data).length>=limit;
if(pin&&/^[-\w]+$/.test(pin)&&!data[pin]){
try{data[pin]=(await get(ref(db,"videoComments/"+videoId+"/"+pin))).val()}catch{}
if(active!==revision||!list.isConnected)return;
}
const keys=Object.keys(data)
.filter(k=>data[k])
.sort((a,b)=>a===pin?-1:b===pin?1:currentCommentSort==="top"
?Number(data[b]?.likes||0)-Number(data[a]?.likes||0)||Number(data[b]?.createdAt||0)-Number(data[a]?.createdAt||0)
:Number(data[b]?.createdAt||0)-Number(data[a]?.createdAt||0)
);

count.textContent="("+keys.length+(keys.length>=limit?"+":"")+")";

list.innerHTML="";

if(!keys.length){
list.innerHTML=
'<p class="empty">No comments yet. Be the first!</p>';
return
}

keys.forEach(k=>{
list.appendChild(
createComment(data[k],k,videoId)
)
})
if(more)list.append(tvButton("Load older comments",()=>loadComments(videoId,limit+12)));
},
e=>{
console.error(e);

const list=$("comments-list");

if(list){
list.innerHTML=
'<p class="empty">Could not load comments.</p>'
}
}
)
currentCommentsUnsubscribe=()=>{revision++;stop()};
}

function getUserChannel(uid){
const key="owner:"+uid,entry=tvChannelCache.get(key);
if(entry&&entry.until>Date.now())return entry.data;
const data=tvLookupUser(uid);tvChannelCache.set(key,{data,until:Date.now()+30000});return data;
}
async function tvLookupUser(uid){
if(!uid)return null;

try{
const q=query(
ref(db,"channels"),
orderByChild("ownerId"),
equalTo(uid),
limitToLast(1)
);

const snap=await get(q);
const channels=snap.val()||{};

for(const[id,c]of Object.entries(channels)){
if(
c&&
!c.terminated&&
!(c.banned&&banIsActive(c.ban))
){
return{id,...c}
}
}
}catch(e){
console.error("Get user channel:",e)
}

return null
}

function createComment(c,id,videoId){
const div=document.createElement("div");
div.className="comment";

const header=document.createElement("div");
header.className="comment-header";

const img=document.createElement("img");
img.className="comment-profile";
img.src=NO_PROFILE;

const userArea=document.createElement("div");

const user=document.createElement("span");
user.className="comment-user";
user.textContent="Loading...";

const date=document.createElement("span");
date.className="comment-date";
date.textContent=formatDate(c.createdAt);

userArea.append(user,date);
header.append(img,userArea);

const text=document.createElement("div");
text.className="comment-text";
text.textContent=c.text||"";

const buttons=document.createElement("div");
buttons.className="comment-buttons";

if(currentUser){
const reply=document.createElement("button");
reply.textContent="Reply";

const replyBox=document.createElement("div");
replyBox.className="reply-box";

const input=document.createElement("textarea");
input.placeholder="Write a reply...";

const send=document.createElement("button");
send.textContent="Reply";
send.className="site-box-primary";

reply.onclick=async()=>{
if(!(await findMyChannels()).length){
return showMessage("Create a channel before replying.")
}

replyBox.style.display=
replyBox.style.display==="block"
?"none"
:"block";

if(replyBox.style.display==="block"){
input.focus()
}
};

send.onclick=async()=>{
const t=input.value.trim();

if(!t){
return showMessage("Write a reply.")
}

if(t.length>2000){
return showMessage("Reply is too long.")
}

send.disabled=true;

try{
await tvPostLimit("post");const r=push(
ref(db,"videoComments/"+videoId+"/"+id+"/replies")
);

await set(r,{
text:t,
uid:currentUser.uid,
email:currentUser.email||"",
createdAt:Date.now()
});
tvMentions(t,{videoId}).catch(console.warn);

try {
const videoSnap = await get(
ref(db, "videos/" + videoId)
);

if (videoSnap.exists()) {
const videoData = videoSnap.val() || {};

await createNotification(videoData.ownerId, {
title: "New comment",
message:
(currentUser.email || "Someone") +
" commented on your video: " +
(videoData.title || "Untitled"),
type: "comment",
videoId: videoId
});
}
} catch (notificationError) {
console.warn(
"Comment notification:",
notificationError
);
}

await createNotification(c.uid, {
title: "New reply",
message:
(currentUser.email || "Someone") +
" replied to your comment.",
type: "reply",
videoId: videoId
});

input.value="";
replyBox.style.display="none";

showMessage("Reply posted!")
}catch(e){
showMessage("Could not post reply: "+e.message)
}finally{
send.disabled=false
}
};

replyBox.append(input,send);
buttons.appendChild(replyBox);
buttons.insertBefore(reply,replyBox)
}

if(currentUser&&c.uid===currentUser.uid){
const edit=document.createElement("button");
edit.textContent="Edit";
edit.onclick=()=>{
const editor=document.createElement("textarea");editor.value=String(c.text||"");editor.maxLength=2000;editor.style.width="100%";
const save=document.createElement("button");save.textContent="Save edit";save.className="site-box-primary";
const cancel=document.createElement("button");cancel.textContent="Cancel";cancel.onclick=()=>{editor.remove();save.remove();cancel.remove();};
save.onclick=async()=>{const value=editor.value.trim();if(!value)return showMessage("Comment cannot be empty.");if(value.length>2000)return showMessage("Comment is too long.");save.disabled=true;try{await update(ref(db,"videoComments/"+videoId+"/"+id),{text:value,editedAt:Date.now()});showMessage("Comment updated.");}catch(error){save.disabled=false;showMessage("Could not edit comment: "+error.message);}};
buttons.append(editor,save,cancel);editor.focus();
};
buttons.appendChild(edit);
const del=document.createElement("button");
del.textContent="Delete";
del.className="site-box-danger";

del.onclick=()=>showSiteBox(
"Delete Comment",
"Delete this comment and its replies?",
[
{text:"Cancel",action:closeSiteBox},
{
text:"Delete",
className:"site-box-danger",
action:async()=>{
try{
await remove(ref(db,"videoComments/"+videoId+"/"+id));
if(tvPinned===id&&currentUser?.uid===tvCommentOwner)await update(ref(db,"videos/"+videoId),{pinnedCommentId:null});
closeSiteBox();
showMessage("Comment, attachments and replies deleted.");
}catch(error){closeSiteBox();showMessage("Comment deletion failed: "+error.message);}
}
}
]
);

buttons.appendChild(del)
}

const replies=document.createElement("div");
replies.className="reply-list";

getUserChannel(c.uid)
.then(channel=>{
if(channel){
void applyChannelPremiumRing(img,{ownerId:c.uid});
user.textContent=channel.name||"Unnamed Channel";

if(channelArtworkImageUrl(channel,"profile")){
img.src=channelArtworkImageUrl(channel,"profile")
}

const open=()=>{
stopVideoPlayback();
openChannel(channel.id)
};

user.onclick=open;
img.onclick=open
}else{
user.textContent="ThoVid user"
}
})
.catch(()=>{
user.textContent="ThoVid user"
});

const replyData=c.replies||{};

Object.keys(replyData)
.sort((a,b)=>
Number(replyData[a]?.createdAt||0)-
Number(replyData[b]?.createdAt||0)
)
.forEach(rid=>{
const r=replyData[rid];

if(!r)return;

const rd=document.createElement("div");
rd.className="reply";

const rh=document.createElement("div");
rh.className="comment-header";

const ri=document.createElement("img");
ri.className="comment-profile";
ri.style.width="34px";
ri.style.height="34px";
ri.src=NO_PROFILE;

const rua=document.createElement("div");

const ru=document.createElement("span");
ru.className="comment-user";
ru.textContent="Loading...";

const rt=document.createElement("span");
rt.className="comment-date";
rt.textContent=formatDate(r.createdAt);

rua.append(ru,rt);
rh.append(ri,rua);

const tx=document.createElement("div");
tx.className="comment-text";
tx.textContent=r.text||"";
tvRich(tx,r.text);if(tvBlocked(r.uid))rd.style.display="none";

rd.append(rh,tx);
rd.append(tvButton("Report reply",()=>openReport("comment",{videoId,commentId:id,replyId:rid})));

getUserChannel(r.uid)
.then(channel=>{
if(channel){
void applyChannelPremiumRing(ri,{ownerId:r.uid});
ru.textContent=channel.name||"Unnamed Channel";

if(channelArtworkImageUrl(channel,"profile")){
ri.src=channelArtworkImageUrl(channel,"profile")
}

const open=()=>{
stopVideoPlayback();
openChannel(channel.id)
};

ru.onclick=open;
ri.onclick=open
}else{
ru.textContent="ThoVid user"
}
});

if(currentUser&&r.uid===currentUser.uid){
const rb=document.createElement("button");
rb.textContent="Delete";
rb.className="site-box-danger";

rb.onclick=()=>showSiteBox(
"Delete Reply",
"Delete this reply?",
[
{text:"Cancel",action:closeSiteBox},
{
text:"Delete",
className:"site-box-danger",
action:async()=>{
await set(
ref(db,"videoComments/"+videoId+"/"+id+"/replies/"+rid),
null
);

closeSiteBox();

showMessage("Reply deleted.")
}
}
]
);

rd.appendChild(rb)
}

replies.appendChild(rd)
});

tvComment(c,id,videoId,div,text,buttons);
div.append(header,text,buttons,replies);

return div
}


async function postComment(videoId) {
const videoCheck=await get(ref(db,"videos/"+videoId));
const currentVideo=videoCheck.val()||{};
if(currentVideo.madeForKids||currentVideo.commentsDisabled){
return showMessage("Comments are turned off for this video.");
}
if (!currentUser) {
return showMessage("Log in to comment.");
}

if (!(await findMyChannels()).length) {
return showMessage("Create a channel before commenting.");
}

const input = $("comment-input");

if (!input) {
return showMessage("Comment box is unavailable.");
}

const text = input.value.trim();
const attachmentInput=$("tv-file");const file=attachmentInput?.files?.[0];if (!text&&!file) {
return showMessage("Write a comment.");
}

if (text.length > 2000) {
return showMessage("Comment is too long.");
}

const btn = $("post-comment-btn");

if (btn) btn.disabled = true;

try {
await tvPostLimit("post");const r = push(ref(db, "videoComments/" + videoId));

const label=btn?.textContent;
let attachment;
try{
if(file&&btn)btn.textContent="Preparing…";
attachment=await tvAttachment(file);
}finally{if(btn)btn.textContent=label}
await set(r, {
text,
...(attachment?{attachment}:{}),
uid: currentUser.uid,
email: currentUser.email || "",
createdAt: Date.now()
});
if(attachmentInput)(attachmentInput.value="",attachmentInput.dispatchEvent(new Event("change")));tvMentions(text,{videoId}).catch(console.warn);

// Notify the owner of the video that received the comment.
try {
const videoSnap = await get(
ref(db, "videos/" + videoId)
);

if (videoSnap.exists()) {
const videoData = videoSnap.val() || {};

if (videoData.ownerId) {
await createNotification(videoData.ownerId, {
title: "New comment",
message:
(currentUser.email || "Someone") +
" commented on your video: " +
(videoData.title || "Untitled"),
type: "comment",
videoId: videoId
});
} else {
console.warn(
"Comment notification: video has no ownerId.",
videoId
);
}
} else {
console.warn(
"Comment notification: video was not found.",
videoId
);
}
} catch (notificationError) {
console.warn(
"Comment notification failed:",
notificationError
);
}

input.value = "";
showMessage("Comment posted!");
} catch (e) {
showMessage(
e.code === "PERMISSION_DENIED"
? "Firebase denied the comment. Check your Database Rules."
: "Could not post comment: " + e.message
);
} finally {
if (btn) btn.disabled = false;
}
}


function formatDate(time){
if(!time)return"";

const d=new Date(Number(time));

return Number.isNaN(d.getTime())
?""
:d.toLocaleString()
}

function getAgeFromBirthDate(value){
if(!value)return null;
const birth=new Date(value+"T12:00:00");
if(Number.isNaN(birth.getTime()))return null;
const today=new Date();
let age=today.getFullYear()-birth.getFullYear();
const beforeBirthday=
today.getMonth()<birth.getMonth()||
(today.getMonth()===birth.getMonth()&&today.getDate()<birth.getDate());
if(beforeBirthday)age--;
return age;
}

function videoHasModerationWarning(video){
return !!(
String(video?.contentWarning||"").trim()||
String(video?.moderationMessage||"").trim()||
String(video?.moderation?.message||"").trim()
);
}

async function isSafeSearchEnabled(){
if(!currentUser)return false;
try{
const [birth,safe]=await Promise.all(["birthDate","safeSearch"].map(k=>get(ref(db,"users/"+currentUser.uid+"/"+k))));
const user={birthDate:birth.val(),safeSearch:safe.val()};
const age=getAgeFromBirthDate(user.birthDate);
return age!==null&&age<18 ? true : user.safeSearch===true;
}catch(e){
console.warn("SafeSearch preference could not load:",e);
return false;
}
}

async function publishDueScheduledVideos(){
if(!currentUser)return;
try{
const snap=await get(query(ref(db,"videos"),orderByChild("ownerId"),equalTo(currentUser.uid)));
const videos=snap.val()||{};
const now=Date.now();
for(const [id,v] of Object.entries(videos)){
if(!v||v.ownerId!==currentUser.uid||!v.scheduledAt)continue;
if(Number(v.scheduledAt)<=now){
await update(ref(db,"videos/"+id),{
scheduledAt:null,
publishedAt:now,
uploaded:v.uploaded||new Date(now).toISOString()
});
await notifyChannelSubscribers(v,id);
}
}
}catch(e){
console.warn("Scheduled publishing check failed:",e);
}
}

async function notifyChannelSubscribers(video,videoId){
if(!video?.channelId)return;
const message={
title:"New video posted",
message:(video.title||"A creator")+" is now available.",
type:"new_video",
videoId,
channelId:video.channelId
};
const recipients=new Set();
try{
const likesSnap=await get(ref(db,"channelLikes/"+video.channelId));
const likers=likesSnap.val()||{};
Object.entries(likers).forEach(([uid,value])=>{
if(value&&uid!==currentUser?.uid)recipients.add(uid);
});
}catch(e){console.warn("Channel liker list unavailable:",e)}
for(const uid of recipients){
await createNotification(uid,message);
}
}

function formatUploadedDate(value){
if(value==null||value==="")return "";

let d;

if(typeof value==="number"){
d=new Date(value);
}else if(typeof value==="string"){
d=new Date(value);
}else if(typeof value.toDate==="function"){
d=value.toDate();
}else if(typeof value.seconds==="number"){
d=new Date(value.seconds*1000);
}else{
return "";
}

if(Number.isNaN(d.getTime()))return "";

return "Uploaded "+
d.toLocaleDateString(undefined,{
year:"numeric",
month:"short",
day:"numeric"
});
}


async function openChannel(channelId){
if(!channelId){
return showMessage("Channel not found.")
}

const token=++videoPageToken;

cleanupVideo();

const snap=await get(ref(db,"channels/"+channelId));

if(token!==videoPageToken)return;

if(!snap.exists()){
$("thovid-sidebar-home")?.click();
return showMessage("Channel not found.")
}

const initial=snap.val();

if(
initial.terminated||
(initial.banned&&banIsActive(initial.ban))
){
if(currentUser?.uid===initial.ownerId){
showBanPage(
initial.terminated
?"terminated"
:"channel",
initial.terminationReason||
initial.ban?.reason
)
}else{
showSiteBox(
"Channel Unavailable",
"This channel is not currently available.",
[
{text:"OK",className:"site-box-primary",action:closeSiteBox}
]
)
}

return
}

closeProfileMenu();
$("app").style.display="none";
$("video-view").style.display="none";
$("channel-view").style.display="block";
tvTop("channel-view");

cleanupChannel();

const pic=$("channel-profile-pic");
const name=$("channel-name");
const likes=$("channel-likes");
const likeBtn=$("like-channel");
if(document.getElementById("thovid-channel-notify"))$("thovid-channel-notify").style.display="none";
$("report-channel-btn").onclick=()=>openReport("channel",{channelId});
const videosDiv=$("channel-videos");

videosDiv.innerHTML=
'<p class="empty">Loading videos...</p>';

const channelRef=ref(db,"channels/"+channelId);

currentChannelUnsubscribe=onValue(
channelRef,
async s=>{
const c=s.val();
const announcementEl=$("channel-announcement");
if(announcementEl){announcementEl.textContent=String(c?.announcement?.text||"");announcementEl.style.display=c?.announcement?.text?"block":"none";}
const announcementEditor=$("channel-announcement-editor");
if(announcementEditor)announcementEditor.style.display=currentUser?.uid===c?.ownerId?"block":"none";
if(c?.appearance)thovidApplyChannelAppearance?.(c);

if(!c){
name.textContent="Channel not found";
likes.textContent="0";
likeBtn.style.display="none";
videosDiv.innerHTML=
'<p class="empty">This channel does not exist.</p>';
return
}

if(
c.terminated||
(c.banned&&banIsActive(c.ban))
){
if(currentUser?.uid===c.ownerId){
showBanPage(
c.terminated
?"terminated"
:"channel",
c.terminationReason||
c.ban?.reason
)
}else{
name.textContent="Channel unavailable";
likeBtn.style.display="none";
videosDiv.innerHTML=
'<p class="empty">This channel is not currently available.</p>'
}

return
}
void applyChannelPremiumRing(pic,c);

name.textContent=c.name||"Unnamed Channel";
$("channel-username").textContent=c.username?"@"+c.username:"";


pic.src=channelArtworkImageUrl(c,"profile");
pic.onerror=()=>pic.src=NO_PROFILE;
const channelBannerEl=$("channel-banner");
if(channelBannerEl){
channelBannerEl.src=channelArtworkImageUrl(c,"banner");
channelBannerEl.style.display=channelArtworkImageUrl(c,"banner")?"block":"none";
channelBannerEl.onerror=()=>{channelBannerEl.removeAttribute("src");channelBannerEl.style.display="none";};
}

const description = String(c.description || "").trim();

const preview = $("channel-description-preview");
const fullButton = $("channel-description-full-btn");
const descriptionArea = $("channel-description-area");

if (preview && fullButton && descriptionArea) {
preview.textContent = "";
fullButton.style.display = "none";
fullButton.onclick = null;

if (description.length > 0) {
const limit = 180;
const isLong = description.length > limit;

preview.textContent = isLong
? description.slice(0, limit).trimEnd() + "..."
: description;

descriptionArea.style.display = "block";

if (isLong) {
fullButton.style.display = "inline-block";

fullButton.onclick = () => {
showFullChannelDescription(description);
};
}
} else {
descriptionArea.style.display = "none";
}
}

const isOwner=currentUser?.uid===c.ownerId;
$("report-channel-btn").style.display=isOwner?"none":"inline-block";
}
);
// The follower controls below own the follow state and notifications.
likeBtn.style.display="none";
likeBtn.onclick=null;

try{
const[vSnap,cSnap]=await Promise.all([
get(ref(db,"videos")),
tvChannels()
]);

const videos=vSnap.val()||{};
const channels=cSnap.val()||{};
const safeSearch=await isSafeSearchEnabled();
const isChannelOwner=currentUser?.uid===channels[channelId]?.ownerId;

if(token!==videoPageToken)return;

videosDiv.innerHTML="";

const keys=Object.keys(videos)
.filter(k=>{
const v=videos[k];

return v&&
(v.channelId===channelId||(Array.isArray(v.collaboratorChannelIds)&&v.collaboratorChannelIds.includes(channelId))||v.collaborationInvites?.[channelId]?.status==="accepted")&&
(isChannelOwner||(!v.private&&!["private","unlisted"].includes(v.visibility)&&!(v.scheduledAt&&Number(v.scheduledAt)>Date.now())))&&
!(safeSearch&&videoHasModerationWarning(v))&&
!v.terminated&&
!(v.banned&&banIsActive(v.ban));
})
.sort((a,b)=>
(Date.parse(videos[b]?.uploaded||"")||0)-
(Date.parse(videos[a]?.uploaded||"")||0)
);

for(const id of keys)if(tvShortWasRejected(id,videos[id]))videos[id].isShort=false;
seriesContext={channelId,keys,videos,channels};
void renderSeries();
tvChannelTools(channelId,channels[channelId]||{},keys,videos,videosDiv);
const grid=tvNode("div");grid.className="tv-grid";
tvShortContext=keys.filter(k=>tvShortCandidate(videos[k])&&!(videos[k].scheduledAt>Date.now())&&!videos[k].private&&!["unlisted","private"].includes(videos[k].visibility));
for(const k of tvShortContext)grid.append(tvChannelUpload(videos[k],k,channels,channelId));
$("channel-shorts-panel").replaceChildren(tvNode("h3","ThoVid Shorts"),tvShortContext.length?grid:tvNode("p","No Shorts yet."));
const activeTab=document.querySelector("[data-channel-tab].active")?.dataset.channelTab;
if(activeTab==="shorts"||activeTab==="home"){
$("channel-shorts-panel").style.display=tvShortContext.length||activeTab==="shorts"?"block":"none";
tvRememberShorts(tvShortContext);
}
const regular=keys.filter(k=>!tvShortCandidate(videos[k]));
if(activeTab==="home"&&!regular.length&&tvShortContext.length)$("channel-videos-panel").style.display="none";
if(!regular.length){
videosDiv.innerHTML=
'<p class="empty">This channel has no videos yet.</p>';
return
}

const cards=document.createDocumentFragment();
for(const k of regular)cards.append(tvChannelUpload(videos[k],k,channels,channelId));
videosDiv.append(cards);

}catch(e){
console.error(e);

if(token!==videoPageToken)return;
if(!seriesContext){seriesLoadFailed=true;void renderSeries()}
videosDiv.innerHTML=
'<p class="empty">Could not load videos.</p>'
}
}

const myChannelButton=$("my-channel-btn");

if(myChannelButton){

myChannelButton.onclick=async()=>{

if(!currentUser){
return showMessage("You must be logged in.")
}

try{

const c=await findMyChannels();

if(!c.length){
return showMessage("You don't have a channel yet.")
}

await checkChannel();

if(currentChannelId){
openChannel(currentChannelId)
}

}catch(e){

showMessage(
"Could not open channel: "+
e.message
)

}

};

}

const backChannel=$("back-channel");

if(backChannel){

backChannel.onclick=()=>{
cleanupChannel();
$("channel-view").style.display="none";
showApp();
restoreCurrentMainTab();
void loadProfileButton();
};

}

async function uploadChannelArtwork(kind,fileInputId,buttonId,previewId){
if(!currentUser||!currentChannelId)return showMessage("You don't have a channel.");
const input=$(fileInputId),file=input?.files?.[0],button=$(buttonId);
if(!file)return showMessage("Choose an image file first.");
if(!/^image\/(jpeg|png|gif|webp|avif)$/i.test(file.type))return showMessage("Choose a JPG, PNG, GIF, WebP, or AVIF image.");
if(file.size>10*1024*1024)return showMessage("Images must be 10 MB or smaller.");
if(kind==="profile"&&file.type.toLowerCase()==="image/gif"){
try{await refreshPremiumStatus();}
catch(error){return showMessage("Could not verify Premium status: "+error.message);}
if(!isPremium)return showMessage("Animated GIF profile pictures require ThoVid Premium.");
}
const form=new FormData();
form.append("channelId",currentChannelId);
form.append("kind",kind);
form.append("image",file,file.name);
button.disabled=true;
const originalText=button.textContent;
button.textContent="Uploading...";
try{
const result={data:await mediaRequest("/profile/upload-artwork",form)};
tvChannelCache.clear();
if(kind==="profile"){
const settingsPreview=$("settings-profile-pic");
if(settingsPreview){settingsPreview.src=result.data.url;settingsPreview.onerror=()=>{settingsPreview.src=NO_PROFILE;};}
const studioPreview=$("studio-profile-picture-preview");
if(studioPreview){studioPreview.src=result.data.url;studioPreview.onerror=()=>{studioPreview.src=NO_PROFILE;};}
await loadProfileButton();
}else{
["settings-banner-preview","studio-profile-banner-preview"].forEach(id=>{
const preview=$(id);
if(preview){preview.src=result.data.url;preview.style.display="block";}
});
const studioImage=$("studio-profile-banner-preview-image");
if(studioImage)studioImage.src=result.data.url;
}
input.value="";
showMessage((kind==="profile"?"Profile picture":"Channel banner")+" uploaded to Google Drive as "+result.data.fileName+"."+(result.data.cleanupPending?" Previous artwork cleanup is pending.":""));
}catch(error){
console.error("CHANNEL ARTWORK UPLOAD:",error);
showMessage("Could not upload "+kind+": "+error.message);
}finally{
button.disabled=false;
button.textContent=originalText;
}
}
$("save-profile-pic")?.addEventListener("click",()=>uploadChannelArtwork("profile","settings-profile-pic-file","save-profile-pic"));
$("save-channel-banner")?.addEventListener("click",()=>uploadChannelArtwork("banner","settings-banner-file","save-channel-banner"));
$("studio-profile-picture-upload")?.addEventListener("click",()=>uploadChannelArtwork("profile","studio-profile-picture-file","studio-profile-picture-upload"));
$("studio-profile-banner-upload")?.addEventListener("click",()=>uploadChannelArtwork("banner","studio-profile-banner-file","studio-profile-banner-upload"));

for(const [id,kind] of [["save-profile-pic","profile"],["studio-profile-picture-upload","profile"],["save-channel-banner","banner"],["studio-profile-banner-upload","banner"]]){
const label=kind==="profile"?"profile picture":"banner";
const button=tvButton("Remove "+label,async()=>{
const channelId=currentChannelId;
if(!channelId)throw Error("Choose your channel first.");
if(!await askSiteConfirmation("Remove "+label,"Permanently delete this "+label+" from Google Drive?","Remove",true))return;
await mediaRequest("/profile/remove-artwork",{channelId,kind});
tvChannelCache.clear();
if(channelId!==currentChannelId)return;
if(kind==="profile"){
for(const target of ["settings-profile-pic","studio-profile-picture-preview","studio-sidebar-profile"])if($(target))$(target).src=NO_PROFILE;
await loadProfileButton();
}else{
for(const target of ["settings-banner-preview","studio-profile-banner-preview-image"])$(target)?.removeAttribute("src");
$("settings-banner-preview").style.display="none";
$("studio-profile-banner-preview").style.display="none";
}
showMessage("Removed "+label+".");
});
button.className="site-box-danger";
$(id)?.after(button);
}

function isGameAdmin(){
return normalizeEmail(currentUser?.email)===ADMIN_EMAIL
}

function closeGame(){

$("game-frame").src="about:blank";

$("game-player-view").style.display="none";
$("games-view").style.display="block";
}

function restoreCurrentMainTab(){
const active=document.querySelector("#main-navigation .main-tab.active")?.id;
if(document.body.classList.contains("category-page-active"))showCategoriesTab(activeVideoCategory||"all");
else if(active==="nav-channels")showChannelsTab();
else showHomeTab();
}
function setMainTab(activeId){
document.querySelectorAll("#main-navigation .main-tab").forEach(el=>el.classList.toggle("active",el.id===activeId));
}
function showHomeTab(){
tvTop("app");
document.querySelectorAll(".thovid-category-link.active").forEach(link=>link.classList.remove("active"));
window.thovidClosePanels?.();
document.body.classList.remove("feed-search");
document.body.classList.remove("channels-tab-active","category-page-active");
searchRequestToken++;
if(searchButton){searchButton.dataset.searchActive="false";searchButton.textContent="Search";searchButton.setAttribute("aria-label","Search");}
categoryRequestToken++;
setMainTab("nav-home");
["channel-info","creator-actions","live-directory"].forEach(id=>$(id).style.display="");
document.querySelectorAll(".live-now-heading").forEach(el=>el.style.display="");
$("channel-directory-view").style.display="none";
$("categories-panel").style.display="none";
$("search-results").innerHTML="";
$("search-results").classList.remove("video-results-grid","channel-results-grid");
$("search-back-btn").style.display="none";
$("recommendations").style.display="grid";
$("recommended-heading").style.display="block";
$("popular-month-section").style.display="block";
$("popular-music-section").style.display="";
$("search-box").value="";
$("search-mode").value="videos";
$("search-box").placeholder="Search videos";
$("search-area").style.display="block";
$("app").style.display="block";
requestAnimationFrame(initThoVidDisplayAds);
showRecommendedVideos();
}
function showChannelsTab(){
document.body.classList.add("channels-tab-active");
categoryRequestToken++;
setMainTab("nav-channels");
["channel-info","creator-actions","live-directory"].forEach(id=>$(id).style.display="none");
document.querySelectorAll(".live-now-heading").forEach(el=>el.style.display="none");
$("search-area").style.display="none";
$("app").style.display="block";
$("recommended-heading").style.display="none";
$("recommendations").style.display="none";
$("popular-month-section").style.display="none";
$("popular-music-section").style.display="none";
$("category-view-controls").style.display="none";
$("categories-panel").style.display="none";
$("channel-directory-view").style.display="block";
tvTop("channel-directory-view");
if(!$("channel-directory-results").querySelector(".channel"))searchChannelDirectory();
}
function showCategoriesTab(category){
cleanupVideos();
document.body.classList.remove("channels-tab-active");
document.body.classList.add("category-page-active");
setMainTab("nav-categories");
["channel-info","creator-actions","live-directory"].forEach(id=>$(id).style.display="none");
document.querySelectorAll(".live-now-heading").forEach(el=>el.style.display="none");
$("search-area").style.display="none";
$("app").style.display="block";
$("channel-directory-view").style.display="none";
$("recommended-heading").style.display="none";
$("popular-month-section").style.display="none";
$("popular-music-section").style.display="none";
$("categories-panel").style.display="none";
$("recommendations").style.display="grid";
$("category-view-controls").style.display="flex";
showCategoryVideos(category || activeVideoCategory || "all");
}




$("nav-home").onclick=showHomeTab;
$("nav-channels").onclick=showChannelsTab;

$("channel-directory-search-btn").onclick=searchChannelDirectory;
$("channel-directory-search").addEventListener("keydown",e=>{if(e.key==="Enter")searchChannelDirectory()});
$("search-mode").addEventListener("change",()=>{
$("search-box").placeholder=$("search-mode").value==="channels"?"Search channel names or usernames":"Search videos";
if($("search-box").value.trim()&&!tvSeparateSearch())searchSite();
});

const gamesLink=$("games-link");

if(gamesLink){
gamesLink.onclick=()=>{
openGames();
};
}

$("sidebar-games-link")?.addEventListener("click",event=>{event.preventDefault();openGames();});

const gamesBack=$("games-back");

if(gamesBack){

gamesBack.onclick=()=>{thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});

$("games-view").style.display="none";

if(currentUser){
$("search-area").style.display="block";
$("channel-info").style.display="";
$("creator-actions").style.display="flex";
$("live-directory").style.display="grid";
document.querySelectorAll(".live-now-heading").forEach(el=>el.style.display="");

$("user-area").style.display="flex";
$("app").style.display="block";

loadProfileButton();
restoreCurrentMainTab();

}else{

showAuth();

}

};

}

const gameBack=$("game-back");

if(gameBack){

gameBack.onclick=closeGame;

}

let currentThoVidGameId=null;
// Send Games API requests to the server with the current persistent view/profile fixes first.
// The remaining hosts stay available as fallbacks if that server is offline.

/* Party Watch API: try Server 1 first, then every configured backup.
Each host must have the same Party Watch routes and shared Firebase data. */
async function partyWatchApi(path, options={}) {
const user=window.currentUser || currentUser;
if(!user) throw new Error("Please sign in first.");
const token=await user.getIdToken();
let lastError=null;
for(const host of UPLOAD_SERVERS){
const controller=new AbortController();
const timer=setTimeout(()=>controller.abort(),12000);
try{
const headers={Authorization:"Bearer "+token,...(options.headers||{})};
if(options.body && !headers["Content-Type"]) headers["Content-Type"]="application/json";
const response=await fetch(host+path,{...options,headers,cache:"no-store",signal:controller.signal});
const body=await response.text().catch(()=>"");
let data={};try{data=body?JSON.parse(body):{};}catch{}
if(response.ok){
if(data && data.success===false) throw new Error(data.error||"Party Watch request failed.");
return data;
}
const message=String(data.error||body||("HTTP "+response.status)).slice(0,220);
const missingRoute=response.status===404 && /endpoint not found|cannot (get|post|put|delete)|not found: (get|post|put|delete) \/party-watch/i.test(message);
if(missingRoute || response.status===405 || response.status>=500){
lastError=new Error("HTTP "+response.status+" from "+host+": "+message);
console.warn("ThoVid Party Watch: trying next server:",host,message);
continue;
}
throw new Error(message||("Party Watch request failed (HTTP "+response.status+")."));
}catch(error){
lastError=error;
if(error.name!=="AbortError" && !/Failed to fetch|NetworkError|Load failed|fetch/i.test(error.message||"")) throw error;
console.warn("ThoVid Party Watch: server connection failed; trying next backup:",host,error.message);
}finally{clearTimeout(timer);}
}
throw new Error("Party Watch could not reach a server with the required route. "+(lastError?.message||"No server responded."));
}
const GAME_API_SERVERS=[...UPLOAD_SERVERS];
async function gameApi(path, options={}) {
if(!currentUser) throw new Error("Please sign in first.");
const token=await currentUser.getIdToken();
let lastError=null;
for(const host of GAME_API_SERVERS){
try{
const headers={Authorization:"Bearer "+token,...(options.body instanceof FormData?{}:{"Content-Type":"application/json"})};
const response=await fetch(host+path,{method:options.method||"POST",headers,body:options.body instanceof FormData?options.body:(options.body===undefined?undefined:JSON.stringify(options.body)),cache:"no-store"});
const data=await response.json().catch(()=>({}));
if(response.ok&&data.success!==false)return {data,host};
const error=new Error(data.error||"Game request failed (HTTP "+response.status+").");
error.status=response.status;
// Retry unavailable/outdated hosts and rate limits. A real account,
// permission, or validation error should be shown instead of hidden.
if(response.status===429&&path.endsWith("/comments")){error.throttled=true;throw error}
if([404,405,408,425,429,501].includes(response.status)||response.status>=500){
lastError=error;continue;
}
throw error;
}catch(error){
lastError=error;
if(error.throttled)throw error;
if(error.status&&![404,405,408,425,429,501].includes(error.status)&&error.status<500)throw error;
// Browser network/CORS failures and server errors move to the next host.
}
}
throw lastError||new Error("ThoVid Games is unavailable on all configured servers.");
}
async function openGames(){
setMainTab("games-link");
cleanupDashboard();cleanupVideo();cleanupChannel();cleanupVideos();
["auth","app","user-area","channel-view","video-view","mod-view","ban-view","dashboard-view","settings-view","game-player-view"].forEach(id=>{const el=$(id);if(el)el.style.display="none";});
$("games-view").style.display="block";
tvTop("games-view");
$("game-upload-box").style.display=(premiumStatusKnown&&isPremium)?"block":"none";
// Premium lookup must never block the public Games directory or make it
// appear unavailable when the subscription API is asleep or offline.
void refreshPremiumStatus().then(()=>{
const page=$("games-view"),uploadBox=$("game-upload-box");
if(page&&page.style.display!=="none"&&uploadBox)uploadBox.style.display=isPremium?"block":"none";
}).catch(error=>console.warn("Games Premium refresh:",error));
await loadGames();
}
async function loadGames(){
const list=$("games-list");if(!list)return;
list.innerHTML='<p class="empty">Loading games...</p>';
try{
const [gamesSnap,channelsSnap,moderatorSnap]=await Promise.all([get(ref(db,"games")),tvChannels(),currentUser?.uid?get(ref(db,"moderators/"+currentUser.uid)).catch(()=>null):Promise.resolve(null)]);
const games=gamesSnap.val()||{},channels=channelsSnap.val()||{};
const canModerateGames=isGameAdmin()||moderatorSnap?.val()===true;
const searchTerm=String($("games-search")?.value||"").trim().toLocaleLowerCase();
const entries=Object.entries(games).filter(([,g])=>{
if(!g||g.status==="hidden"||g.status==="removed")return false;
if(!searchTerm)return true;
const channelEntry=Object.entries(channels).find(([channelId,c])=>channelId===String(g.channelId||"")||(c&&c.ownerId===g.ownerId));
const channel=channelEntry?channels[channelEntry[0]]:null;
const creator=String(g.channelName||channel?.name||g.creatorName||"");
return [g.title,g.name,g.description,creator].some(value=>String(value||"").toLocaleLowerCase().includes(searchTerm));
});
list.replaceChildren();
if(!entries.length){list.innerHTML='<p class="empty">'+(searchTerm?'No games match your search.':'No games have been published yet.')+'</p>';return;}
entries.sort((a,b)=>Number(b[1].createdAt||0)-Number(a[1].createdAt||0)).forEach(([id,game])=>{
const card=document.createElement("div");card.className="game-card";card.style.cssText="border:1px solid #ddd;background:#fff;padding:10px;min-width:0";
const img=document.createElement("img");img.src=game.thumbnail||NO_PROFILE;img.alt=(game.title||game.name||"Game")+" thumbnail";img.style.cssText="width:100%;aspect-ratio:16/9;object-fit:cover;display:block";img.onerror=()=>{img.src=NO_PROFILE;};
const title=document.createElement("h3");title.textContent=game.title||game.name||"Untitled game";
const description=document.createElement("p");description.textContent=game.description||"";description.title=game.description||"";description.style.cssText="white-space:pre-wrap;overflow-wrap:anywhere;display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:3;line-clamp:3;overflow:hidden;text-overflow:ellipsis;min-height:3.9em;line-height:1.3em";
const channelEntry=Object.entries(channels).find(([channelId,c])=>channelId===String(game.channelId||"")||(c&&c.ownerId===game.ownerId));
const channelId=String(game.channelId||(channelEntry&&channelEntry[0])||"");
const channel=channelId?channels[channelId]:null;
const channelName=thovidSafeChannelLabel(channel?.name||game.channelName,"ThoVid creator");
const creator=document.createElement("p");creator.style.cssText="margin:5px 0;color:#555;font-size:13px";
if(channelId){const link=document.createElement("a");link.href="/channel="+encodeURIComponent(channelId);link.textContent=channelName;link.style.cssText="color:#065fd4;text-decoration:none;font-weight:bold";link.onclick=e=>{e.preventDefault();openChannel(channelId)};creator.append("By ",link);}
else creator.textContent="By "+channelName;
const meta=document.createElement("p");meta.style.cssText="margin:4px 0 8px;color:#666;font-size:12px";meta.textContent=(Number(game.views)||0)+" views · "+(Number(game.likes)||0)+" likes · "+(Number(game.dislikes)||0)+" dislikes";
const play=document.createElement("button");play.type="button";play.textContent="Play";play.onclick=()=>openGame(id,game);
card.append(img,title,description,creator,meta,play);
if(currentUser&&isPremium&&String(game.ownerId||"")===String(currentUser.uid)){const ownDel=document.createElement("button");ownDel.textContent="Delete my game";ownDel.style.cssText="margin-left:6px;padding:8px 12px;cursor:pointer";ownDel.onclick=async()=>{if(!confirm("Permanently delete your game from ThoVid and Google Drive? Its views, votes and comments will also be deleted. This cannot be undone."))return;ownDel.disabled=true;ownDel.textContent="Deleting...";try{await gameApi("/games/"+encodeURIComponent(id),{method:"DELETE"});showMessage("Your game was deleted.");await loadGames();}catch(e){ownDel.disabled=false;ownDel.textContent="Delete my game";showMessage("Could not delete your game: "+e.message);}};card.appendChild(ownDel);}if(canModerateGames){const del=document.createElement("button");del.textContent="Ban & Delete";del.style.cssText="margin-left:6px;background:#b3261e;color:#fff;border:0;padding:8px 12px;cursor:pointer";del.title="Permanently ban this game and delete its Google Drive file and Firebase data";del.onclick=async()=>{if(!confirm("Ban and permanently delete this game? Its Google Drive HTML file, game record, views, votes and comments will be deleted. This cannot be undone."))return;del.disabled=true;del.textContent="Deleting...";try{await gameApi("/games/"+encodeURIComponent(id)+"/ban-delete",{body:{}});showMessage("Game banned and permanently deleted.");await loadGames();}catch(e){del.disabled=false;del.textContent="Ban & Delete";showMessage("Could not ban and delete game: "+e.message);}};card.appendChild(del);}
list.appendChild(card);
});
}catch(e){console.error("Games:",e);list.innerHTML='<p class="empty">Could not load games.</p>';showMessage("Could not load games: "+e.message);}
}
async function findPlayableGameHost(gameId){
const path="/games/"+encodeURIComponent(gameId)+"/play";
const checks=UPLOAD_SERVERS.map(async host=>{
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
try{
// Use a real GET probe with a one-byte range. Some hosts/routes do
// not implement HEAD correctly even though their player GET works.
const response=await fetch(host+path,{method:"GET",headers:{Range:"bytes=0-0"},cache:"no-store",signal:controller.signal});
if(!response.ok&&response.status!==206)throw new Error("HTTP "+response.status);
try{await response.body?.cancel();}catch{}
return host;
}finally{clearTimeout(timer);}
});
return await Promise.any(checks);
}
async function openGame(id,game){
if(!id||!game)return;
currentThoVidGameId=id;
$("games-view").style.display="none";$("game-player-view").style.display="block";
tvTop("game-player-view");
$("game-player-title").textContent=game.title||game.name||"ThoVid Game";
$("game-player-description").textContent=game.description||"";
$("game-player-stats").textContent=(Number(game.views)||0)+" views · "+(Number(game.likes)||0)+" likes · "+(Number(game.dislikes)||0)+" dislikes";
$("game-like").setAttribute("aria-pressed","false");
$("game-dislike").setAttribute("aria-pressed","false");
$("game-like").classList.remove("game-vote-active");
$("game-dislike").classList.remove("game-vote-active");
if(game.driveFileId){
$("game-frame").src="about:blank";
try{
const host=await findPlayableGameHost(id);
tvSave("games",[{id,title:game.title||game.name||"Game"},...tvRead("games").filter(x=>x.id!==id)].slice(0,6));
$("game-frame").src=host+"/games/"+encodeURIComponent(id)+"/play";
}catch(error){
console.error("ThoVid game playback failed on every configured server:",error);
showMessage("This game server is currently unavailable. ThoVid checked all configured game servers; please try again shortly.");
}
}else if(game.url){$("game-frame").src=game.url;}
else {$("game-frame").src="about:blank";showMessage("This game has no playable HTML file.");}
// A new ID is generated for every deliberate open; backup retries share it.
const visitId=(typeof crypto!=="undefined"&&crypto.randomUUID)?crypto.randomUUID().replace(/-/g,""):("visit_"+Date.now()+"_"+Math.random().toString(36).slice(2));
try{await gameApi("/games/"+encodeURIComponent(id)+"/view",{body:{visitId}});}
catch(e){console.warn("Game view tracking:",e.message);}
await refreshCurrentGameStats();
await loadGameComments(id);
}
async function refreshCurrentGameStats(){
if(!currentThoVidGameId)return;
try{
const result=await gameApi("/games/"+encodeURIComponent(currentThoVidGameId)+"/stats",{method:"GET"});
const stats=result.data.stats||{};
$("game-player-stats").textContent=(Number(stats.views)||0)+" views · "+(Number(stats.likes)||0)+" likes · "+(Number(stats.dislikes)||0)+" dislikes";
const vote=result.data.vote||null;
$("game-like").setAttribute("aria-pressed",String(vote==="like"));
$("game-dislike").setAttribute("aria-pressed",String(vote==="dislike"));
$("game-like").classList.toggle("game-vote-active",vote==="like");
$("game-dislike").classList.toggle("game-vote-active",vote==="dislike");
}catch(e){console.warn("Could not refresh game stats:",e.message);}
}
async function loadGameComments(id){
const list=$("game-comment-list");list.innerHTML='<p class="empty">Loading comments...</p>';
try{
const result=await gameApi("/games/"+encodeURIComponent(id)+"/comments",{method:"GET"}), comments=result.data.comments||{};list.replaceChildren();
const rows=Object.entries(comments).sort((a,b)=>Number(a[1]?.createdAt||0)-Number(b[1]?.createdAt||0));
if(!rows.length){list.innerHTML='<p class="empty">No comments yet.</p>';return;}
for(const [commentId,comment] of rows){
const item=document.createElement("div");item.className="game-comment";
const header=document.createElement("div");header.className="game-comment-header";
const img=document.createElement("img");img.className="game-comment-profile";img.alt="Channel profile picture";img.src=comment.profilePic||NO_PROFILE;
const author=document.createElement("a");author.className="game-comment-author";author.textContent=thovidSafeChannelLabel(comment.channelName||comment.author,"ThoVid user");
const channelId=String(comment.channelId||"");
const setChannel=(channel)=>{
if(channel){
author.textContent=channel.name||channel.username||"ThoVid channel";
img.src=channelArtworkImageUrl(channel,"profile")||NO_PROFILE;
const targetId=String(channel.id||channelId);
if(targetId){author.href="/channel="+encodeURIComponent(targetId);author.onclick=e=>{e.preventDefault();openChannel(targetId);};img.style.cursor="pointer";img.onclick=()=>openChannel(targetId);}
}else{
img.src=comment.profilePic||NO_PROFILE;
author.textContent=String(comment.author||"").includes("@")?"ThoVid user":(comment.channelName||comment.author||"ThoVid user");
if(channelId){author.href="/channel="+encodeURIComponent(channelId);author.onclick=e=>{e.preventDefault();openChannel(channelId);};}
}
};
if(channelId){
get(ref(db,"channels/"+channelId)).then(channelSnap=>{
const publicChannel=channelSnap.val();
if(publicChannel)setChannel({...publicChannel,id:channelId});
else setChannel(null);
}).catch(()=>setChannel(null));
}else if(comment.uid){
author.textContent="Loading channel...";
getUserChannel(comment.uid).then(setChannel).catch(()=>setChannel(null));
}
const date=document.createElement("span");date.className="game-comment-date";date.textContent=formatDate(comment.createdAt);
const authorWrap=document.createElement("div");authorWrap.append(author,date);header.append(img,authorWrap);
const body=document.createElement("p");body.className="game-comment-text";body.textContent=comment.text||"";
item.append(header,body);list.appendChild(item);
item.append(tvButton("Report comment",()=>openReport("comment",{gameId:id,commentId})));
}
}catch(e){list.textContent="Could not load comments: "+e.message;}
}
const addGameButton=$("add-game");
if(addGameButton)addGameButton.onclick=async()=>{
if(!currentUser)return showAuth();
await refreshPremiumStatus();
if(!isPremium)return showMessage("An active ThoVid Premium membership is required to upload games.");
const title=$("game-name").value.trim(),description=$("game-description").value.trim(),thumbnail=$("game-thumbnail").value.trim(),file=$("game-file").files?.[0];
if(!title)return showMessage("Enter a game title.");
if(!file)return showMessage("Choose an HTML game file.");
if(!/\.html?$/i.test(file.name)||file.size>20*1024*1024)return showMessage("Choose one .html or .htm file up to 20 MB.");
const form=new FormData();form.append("title",title);form.append("description",description);form.append("thumbnail",thumbnail);form.append("gameFile",file,file.name);
const status=$("game-upload-status");addGameButton.disabled=true;status.textContent="Uploading game to Google Drive...";
try{
const result=await gameApi("/games/upload",{body:form});
$("game-name").value="";$("game-description").value="";$("game-thumbnail").value="";$("game-file").value="";
status.textContent="Game published successfully.";await loadGames();
}catch(e){status.textContent="Upload failed: "+e.message;showMessage("Could not upload game: "+e.message);}
finally{addGameButton.disabled=false;}
};
$("game-like").onclick=async()=>{if(!currentThoVidGameId)return;try{const vote=$("game-like").getAttribute("aria-pressed")==="true"?"none":"like";await gameApi("/games/"+currentThoVidGameId+"/vote",{body:{vote}});await refreshCurrentGameStats();showMessage(vote==="none"?"Like removed.":"Like saved.");}catch(e){showMessage(e.message);}};
$("game-dislike").onclick=async()=>{if(!currentThoVidGameId)return;try{const vote=$("game-dislike").getAttribute("aria-pressed")==="true"?"none":"dislike";await gameApi("/games/"+currentThoVidGameId+"/vote",{body:{vote}});await refreshCurrentGameStats();showMessage(vote==="none"?"Dislike removed.":"Dislike saved.");}catch(e){showMessage(e.message);}};
$("game-comment-submit").onclick=async()=>{
const text=$("game-comment-input").value.trim();if(!currentThoVidGameId||!text)return showMessage("Write a comment first.");
const button=$("game-comment-submit");button.disabled=true;
try{await tvPostLimit("post");await gameApi("/games/"+currentThoVidGameId+"/comments",{body:{text}});$("game-comment-input").value="";$("game-comment-status").textContent="Comment posted.";await loadGameComments(currentThoVidGameId);}
catch(e){$("game-comment-status").textContent=e.message;}
finally{button.disabled=false;}
};

$("masthead-search-form")?.addEventListener("submit",e=>{e.preventDefault();searchSite()});
let searchRequestToken = 0;
const searchButton=$("search-btn");
function tvSeparateSearch(){
 return /^\/(?:channel=|video=|games(?:\/|$))/.test(location.pathname)||document.body.dataset.page!=="index"
}
function tvSearchPath(term,mode,sort){
 const params=new URLSearchParams()
 if(mode==="channels")params.set("mode","channels")
 else if(sort&&sort!=="relevance")params.set("sort",sort)
 return "/search="+encodeURIComponent(term)+(params.size?"?"+params:"")
}
// Keep the global search bar above the Games directory and player.
if(document.body.dataset.page==="games"){
 for(const id of ["games-view","game-player-view"]){
 const page=$(id)
 Object.assign(page.style,{position:"static",inset:"auto",overflow:"visible"})
 }
}
const incomingSearch=new URLSearchParams(location.search)
const searchPath=incomingSearch.get("route")
if(document.body.dataset.page==="index"&&searchPath?.startsWith("/search=")){
 incomingSearch.delete("route")
 history.replaceState({thovidRoute:true,type:"search"},"",searchPath+(incomingSearch.size?"?"+incomingSearch:"")+location.hash)
 document.body.classList.add("feed-search")
}
const searchOrigin=document.referrer.startsWith(location.origin+"/")?new URL(document.referrer).pathname:""
const returnLabel=searchOrigin.startsWith("/channel=")?"channel":searchOrigin.startsWith("/games")?"Games":searchOrigin.startsWith("/video=")?"video":""
$("search-box").addEventListener("input",()=>{
 if(searchButton.dataset.searchActive==="true"&&$("search-box").value.trim()){
 searchButton.dataset.searchActive="false"
 searchButton.textContent="Search"
 searchButton.title="Search"
 searchButton.setAttribute("aria-label","Search")
 }
})

if(searchButton){
searchButton.onclick=()=>{
if(searchButton.dataset.searchActive === "true"){
searchRequestToken++;
$("search-results").innerHTML="";
$("search-box").value="";
searchButton.dataset.searchActive="false";
searchButton.textContent="Search";
searchButton.setAttribute("aria-label","Search");
$("search-back-btn").style.display="none";
$("search-area").style.display="block";
if($("search-mode").value === "channels"){
$("search-mode").value="videos";
$("search-box").placeholder="Search videos";
}
showHomeTab();
thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});
$("search-box").focus();
return;
}
searchSite();
};
}

$("search-box").addEventListener("keydown",e=>{
if(e.key==="Enter"){e.preventDefault();searchSite()}
});

let activeVideoCategory = null;
let categoryRequestToken = 0;

function showRecommendedVideos(){
document.body.classList.remove("category-page-active");
$("popular-music-section").style.display="";
activeVideoCategory = null;
if($("categories-panel"))$("categories-panel").style.display="none";
if($("channel-directory-view"))$("channel-directory-view").style.display="none";
if($("popular-month-section"))$("popular-month-section").style.display="block";
$("search-results").innerHTML="";
$("search-back-btn").style.display="none";
$("recommendations").style.display="grid";
$("category-view-controls").style.display = "none";
$("recommended-heading").style.display = "block";
$("recommendations").innerHTML = "";
document.querySelectorAll(".search-category-tab").forEach(button=>{
button.classList.toggle("active", button.dataset.videoCategory === "all");
});
loadVideos();
}

async function showCategoryVideos(category){
tvTop("app");
window.thovidClosePanels?.();
document.body.classList.remove("feed-search");
cleanupVideos();
activeVideoCategory = category;
const categoryRequest = ++categoryRequestToken;
$("categories-panel").style.display="none";
$("recommendations").style.display="grid";
$("category-view-controls").style.display = "flex";
$("recommended-heading").style.display = "none";
$("category-view-title").textContent =
category === "all" ? "All Videos" : category + " Videos";
document.body.classList.add("category-page-active");
document.querySelectorAll(".thovid-category-link").forEach(link=>{
link.classList.toggle("active",String(link.dataset.videoCategory||"").toLowerCase()===String(category).toLowerCase());
});
$("recommendations").innerHTML = '<p class="empty">Loading videos...</p>';

document.querySelectorAll(".search-category-tab").forEach(button=>{
button.classList.toggle("active", button.dataset.videoCategory === category);
});

try{
const [vSnap,cSnap] = await Promise.all([
get(ref(db,"videos")),
tvChannels()
]);
const videos = vSnap.val() || {};
const channels = cSnap.val() || {};
const safeSearch = await isSafeSearchEnabled();

const matching = Object.entries(videos)
.filter(([id,v])=>{
if(!v || v.terminated ||
(safeSearch && videoHasModerationWarning(v)) ||
(v.banned && banIsActive(v.ban)) ||
(v.scheduledAt && Number(v.scheduledAt) > Date.now())) return false;

if(channelIsUnavailable(channels[v.channelId])) return false;
return category === "all" ||
String(v.videoType || v.category || "").trim().toLowerCase() === category.toLowerCase();
})
.sort((a,b)=>
videoPublishedTimestamp(b[1]) - videoPublishedTimestamp(a[1])
);

if(categoryRequest!==categoryRequestToken || !document.body.classList.contains("category-page-active"))return;
const output = $("recommendations");
output.innerHTML = "";
if(!matching.length){
output.innerHTML = '<p class="empty">No videos found in this category yet.</p>';
return;
}
renderCategoryCards(output,category,matching,channels);
}catch(error){
if(categoryRequest!==categoryRequestToken)return;
console.error("ThoVid category page:",error);
$("recommendations").innerHTML =
'<p class="empty">Could not load this category. Please try again.</p>';
}
}



async function searchSite(){
tvTop("app");
tvBusy();const requestToken = ++searchRequestToken;
const raw=$("search-box").value.trim();
const q=raw.toLocaleLowerCase();
const results=$("search-results");
const mode=$("search-mode")?.value||"videos";
if(!q){showHomeTab();return;}
window.thovidClosePanels?.();
categoryRequestToken++;
activeVideoCategory=null;
document.body.classList.remove("category-page-active","channels-tab-active");
document.body.classList.add("feed-search");

$("search-area").style.display="block";
$("app").style.display="block";
$("search-back-btn").style.display="inline-block";
$("search-back-btn").setAttribute("aria-hidden","false");
$("search-back-btn").textContent=returnLabel&&history.length>1?"← Back":"← Back to Home";
if(searchButton){
searchButton.dataset.searchActive="true";
searchButton.textContent="×";
searchButton.setAttribute("aria-label","Clear search and return home");
searchButton.title="Clear search";
}
$("recommended-heading").style.display="none";
$("category-view-controls").style.display="none";
$("recommendations").style.display="none";
results.classList.toggle("video-results-grid", mode !== "channels");
results.classList.toggle("channel-results-grid", mode === "channels");
$("categories-panel").style.display="none";
$("channel-directory-view").style.display="none";
$("search-back-btn").style.display="inline-block";
results.innerHTML='<p class="empty">Searching...</p>';
try{
const cSnap=await tvChannels();
const channels=cSnap.val()||{};
if(requestToken!==searchRequestToken)return;
const terms=q.replace(/^@/,"").split(/\s+/).filter(Boolean);
results.innerHTML="";
let found=false;
if(mode==="channels"){
for(const [id,c] of Object.entries(channels)){
if(!c||channelIsUnavailable(c)||tvBlocked(c.ownerId))continue;
const hay=[c.name,c.username,c.description].join(" ").toLocaleLowerCase();
if(!terms.every(term=>hay.includes(term)))continue;
found=true;
const row=document.createElement("div");row.className="channel";row.style.cursor="pointer";
const head=document.createElement("div");head.style.display="flex";head.style.alignItems="center";head.style.gap="10px";
const pic=document.createElement("img");pic.className="video-channel-pic";pic.src=channelArtworkImageUrl(c,"profile");pic.alt="";
pic.onerror=()=>{pic.src=NO_PROFILE};
const info=document.createElement("div");
const name=document.createElement("strong");name.textContent=c.name||"Unnamed channel";
const username=document.createElement("div");username.style.color="#777";username.style.fontSize="13px";username.textContent=c.username||"";
const desc=document.createElement("div");desc.style.marginTop="5px";desc.textContent=String(c.description||"").slice(0,180);
info.append(name,username,desc);head.append(pic,info);row.append(head);row.onclick=()=>openChannel(id);results.append(row);
}
}else{
const vSnap=Date.now()-tvCardsAt<60000&&Object.keys(tvCards).length?{val:()=>tvCards}:await get(ref(db,"videos"));
const videos=vSnap.val()||{};
if(requestToken!==searchRequestToken)return;
const safeSearch=await isSafeSearchEnabled();
const visible=[];
let promotedSearchIds=new Set();
if(mode==="videos"&&(!currentUser||(premiumStatusKnown&&!isPremium))){
try{
const ads=await getThoVidActiveAds(videos,channels,terms);
if(requestToken!==searchRequestToken)return;
for(const ad of ads){
const v=videos[ad.videoId];if(!v)continue;
if(safeSearch&&videoHasModerationWarning(v))continue;
const card=createThoVidAdCard(v,ad.videoId);
if(card){results.appendChild(card);promotedSearchIds.add(ad.videoId);found=true;}
}
}catch(adError){console.warn("ThoVid search ads could not be loaded:",adError);}
}
for(const [id,v] of Object.entries(videos)){
if(!v||v.private||["private","unlisted"].includes(v.visibility)||v.terminated||(safeSearch&&videoHasModerationWarning(v))||(v.banned&&banIsActive(v.ban))||(v.scheduledAt&&Number(v.scheduledAt)>Date.now()))continue;
const c=channels[v.channelId];if(tvBlocked(v.ownerId)||channelIsUnavailable(c))continue;
const hay=[v.title,v.description,v.videoType,c?.name,c?.username,...(Array.isArray(v.tags)?v.tags:[])].join(" ").toLocaleLowerCase();
if(terms.every(term=>hay.includes(term))){
const title=String(v.title||"").toLocaleLowerCase(),desc=String(v.description||"").toLocaleLowerCase();
visible.push({id,v,score:(title===q?100:0)+(title.includes(q)?35:0)+(desc.includes(q)?10:0)});
}
}
if(requestToken!==searchRequestToken)return;
const sort=$("search-sort")?.value||"relevance";
visible.sort((a,b)=>{
const dateA=Number(a.v.publishedAt||Date.parse(a.v.uploaded)||0),dateB=Number(b.v.publishedAt||Date.parse(b.v.uploaded)||0);
if(sort==="newest")return dateB-dateA;
if(sort==="oldest")return dateA-dateB;
if(sort==="views")return Number(b.v.views||0)-Number(a.v.views||0);
if(sort==="likes")return Number(b.v.likes||0)-Number(a.v.likes||0);
return b.score-a.score||Number(b.v.views||0)-Number(a.v.views||0);
});
for(const item of visible){if(promotedSearchIds.has(item.id))continue;found=true;results.appendChild(createVideoElement(item.v,item.id,channels));}
}
if(requestToken!==searchRequestToken)return;
if(!found)results.innerHTML=mode==="channels"?'<p class="empty">No channels found. Try another name or username.</p>':'<p class="empty">No videos found. Try fewer words or another search term.</p>';
}catch(e){
if(requestToken!==searchRequestToken)return;
console.error("ThoVid search:",e);
results.textContent="Search failed: "+(e.message||"Unknown error");
}
}

async function searchChannelDirectory(){
const input=$("channel-directory-search"),out=$("channel-directory-results");
const q=(input?.value||"").trim().toLocaleLowerCase();
out.classList.add("channel-directory-grid");
out.innerHTML='<p class="empty">Loading channels...</p>';
try{
const snap=await tvChannels(),channels=snap.val()||{};
const terms=q.split(/\s+/).filter(Boolean);out.innerHTML="";let count=0;
for(const [id,c] of Object.entries(channels)){
if(!c||channelIsUnavailable(c))continue;
const hay=[c.name,c.username,c.description].join(" ").toLocaleLowerCase();
if(!terms.every(t=>hay.includes(t)))continue;
count++;
const row=document.createElement("div");row.className="channel";row.style.cursor="pointer";
const pic=document.createElement("img");pic.className="directory-profile";pic.src=channelArtworkImageUrl(c,"profile");pic.alt=(c.name||"Channel")+" profile picture";
void applyChannelPremiumRing(pic,c);
pic.onerror=()=>{if(pic.src!==NO_PROFILE)pic.src=NO_PROFILE};
const details=document.createElement("div");details.className="directory-details";
const title=document.createElement("strong");title.textContent=c.name||"Unnamed channel";
const username=document.createElement("div");username.style.color="#777";username.textContent=c.username||"";
const desc=document.createElement("div");desc.className="directory-description";desc.textContent=String(c.description||"").slice(0,160);
details.append(title,username,desc);row.append(pic,details);row.onclick=()=>openChannel(id);out.appendChild(row);
}
if(!count)out.innerHTML='<p class="empty">No channels found.</p>';
}catch(e){console.error("Channel directory:",e);out.textContent="Could not search channels: "+e.message;}
}
document.querySelectorAll(".search-category-tab").forEach(button=>{
button.addEventListener("click",()=>{
$("search-results").innerHTML="";
$("search-back-btn").style.display="none";
setMainTab("nav-categories");
$("popular-month-section").style.display="none";
$("recommendations").style.display="grid";
showCategoryVideos(button.dataset.videoCategory || "all");
});
});
$("search-back-btn")?.addEventListener("click",()=>{
if(returnLabel&&history.length>1){history.back();return}
showHomeTab();
thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});

});

$("search-sort")?.addEventListener("change",()=>{if($("search-box").value.trim()&&!tvSeparateSearch())searchSite()});



let birthDatePromptOpen=false;

function showBirthDatePrompt(){
if(!currentUser||birthDatePromptOpen)return;
birthDatePromptOpen=true;

const box=$("site-box-container");
box.innerHTML="";

const panel=document.createElement("div");
panel.className="site-box";
panel.setAttribute("role","dialog");
panel.setAttribute("aria-modal","true");

const heading=document.createElement("div");
heading.className="site-box-title";
heading.textContent="Welcome to ThoVid";

const message=document.createElement("div");
message.className="site-box-message";
message.textContent="Before continuing, enter your birth date. This helps ThoVid apply the correct safety settings. You can change it later in Settings.";

const date=document.createElement("input");
date.type="date";
date.max=birthDateMax;
date.style.width="100%";
date.setAttribute("aria-label","Birth date");

const buttons=document.createElement("div");
buttons.className="site-box-buttons";

const save=document.createElement("button");
save.type="button";
save.className="site-box-primary";
save.textContent="Save birth date";

save.onclick=async()=>{
const value=date.value;
const age=getAgeFromBirthDate(value);
if(!value||age===null||age<0||age>120){
showMessage("Enter a valid birth date.");
return;
}

save.disabled=true;
try{
const accountRef=ref(db,"users/"+currentUser.uid);
const accountSnap=await get(accountRef);
const account=accountSnap.val()||{};
await update(accountRef,{
email:currentUser.email||account.email||"",
birthDate:value,
safeSearch:age<18?true:(account.safeSearch===true)
});
birthDatePromptOpen=false;
closeSiteBox();
showMessage(age<18
?"Birth date saved. SafeSearch is required for accounts under 18."
:"Birth date saved. You can control SafeSearch in Settings.");
await refreshSafeSearchControl();
}catch(error){
console.error("Birth date setup:",error);
showMessage("Could not save birth date: "+(error.message||"Unknown error."));
save.disabled=false;
}
};

buttons.appendChild(save);
panel.append(heading,message,date,buttons);
box.appendChild(panel);
box.style.display="flex";
date.focus();
}

async function refreshSafeSearchControl(){
if(!currentUser)return;
const snap=await get(ref(db,"users/"+currentUser.uid));
const account=snap.val()||{};
const age=getAgeFromBirthDate(account.birthDate);
const toggle=$("settings-safesearch");
if(toggle){
toggle.checked=age!==null&&age<18?true:account.safeSearch===true;
toggle.disabled=age!==null&&age<18;
toggle.setAttribute("aria-checked",String(toggle.checked));
}
}

function setAuthError(message){
const errorBox=$("auth-error");
if(!errorBox)return;
errorBox.textContent=message||"";
errorBox.style.display=message?"block":"none";
}

function setAuthLoading(loading,message){
const loadingBox=$("auth-loading");
const loginButton=$("login");
const signupButton=$("signup");
if(loadingBox){
loadingBox.textContent=message||"This may take a while. Please keep this window open.";
loadingBox.style.display=loading?"block":"none";
}
if(loginButton)loginButton.disabled=!!loading;
if(signupButton)signupButton.disabled=!!loading;
if(loading)setAuthError("");
}

function friendlyAuthError(error){
const code=String(error?.code||"");
const messages={
"auth/invalid-credential":"The email or password is incorrect. Check both and try again.",
"auth/wrong-password":"The password is incorrect. Please try again or use Forgot password.",
"auth/user-not-found":"No account was found with that email address.",
"auth/invalid-email":"Enter a valid email address.",
"auth/too-many-requests":"Too many attempts. Please wait a little while before trying again.",
"auth/network-request-failed":"A network error occurred. Check your connection and try again.",
"auth/user-disabled":"This account has been disabled. Contact ThoVid support.",
"auth/email-already-in-use":"An account already exists with this email address.",
"auth/weak-password":"Choose a stronger password (at least 6 characters)."
};
return messages[code]||error?.message||"Something went wrong. Please try again.";
}

function openAuthDialog(mode){
$("account-entry-menu").style.display="none";
$("account-entry-btn").setAttribute("aria-expanded","false");
setAuthError("");
setAuthLoading(false);
document.body.classList.add("auth-page-open");
$("auth").style.display="block";
$("login").style.display="inline-block";
$("signup").style.display="inline-block";
$("auth-switch-login")?.classList.remove("active");
$("auth-switch-signup")?.classList.remove("active");
$("password").autocomplete="current-password";
$("auth").dataset.mode=mode||"login";
$("email").focus();
}
function closeAuthDialog(){
$("auth").style.display="none";
document.body.classList.remove("auth-page-open");
}
$("account-entry-btn").addEventListener("click",()=>openAuthDialog("login"));
$("auth-games-link")?.addEventListener("click",event=>{event.preventDefault();closeAuthDialog();$("games-link")?.click();});
$("open-login-btn").addEventListener("click",()=>openAuthDialog("login"));
$("open-signup-btn").addEventListener("click",()=>openAuthDialog("signup"));
$("auth-close-btn").addEventListener("click",closeAuthDialog);
$("auth-switch-login").addEventListener("click",()=>openAuthDialog("login"));
$("auth-switch-signup").addEventListener("click",()=>openAuthDialog("signup"));
$("email").addEventListener("input",()=>setAuthError(""));
$("password").addEventListener("input",()=>setAuthError(""));
$("auth").addEventListener("click",event=>{if(event.target===$("auth"))closeAuthDialog();});
document.addEventListener("keydown",event=>{
if(event.key==="Escape"){
closeAuthDialog();
$("account-entry-menu").style.display="none";
$("account-entry-btn").setAttribute("aria-expanded","false");
}
});
$("auth").style.display="none";

$("signup").onclick=async()=>{
const email=$("email").value.trim();
const pass=$("password").value;

if(!email||!pass){
setAuthError("Enter both your email address and password.");
return;
}

try{
setAuthLoading(true,"Creating your account... This may take a while.");
const credential=await createUserWithEmailAndPassword(auth,email,pass);

// SafeSearch starts enabled until the user supplies their birth date.
await update(ref(db,"users/"+credential.user.uid),{
email,
safeSearch:true
});

showMessage("Account created. Please enter your birth date to finish setting up your account.");
}catch(e){
console.warn("ThoVid signup failed:",e);
setAuthError(friendlyAuthError(e));
$("password").focus();
}finally{
if(!auth.currentUser)setAuthLoading(false);
}
};

$("login").onclick=async()=>{
const email=$("email").value.trim();
const pass=$("password").value;

if(!email||!pass){
setAuthError("Enter both your email address and password.");
return;
}

try{
setAuthLoading(true,"Signing you in... This may take a while.");
const signed=await signInWithEmailAndPassword(
auth,
email,
pass
);

void tvRecordLogin(signed.user);
showMessage("Logged in successfully!")
}catch(e){
console.warn("ThoVid login failed:",e);
setAuthError(friendlyAuthError(e));
$("password").focus();
}finally{
if(!auth.currentUser)setAuthLoading(false);
}
};

$("forgot-password").onclick=async()=>{
const email=$("email").value.trim();

if(!email){
return showSiteBox(
"Forgot Password",
"Enter your email address first.",
[
{
text:"OK",
className:"site-box-primary",
action:closeSiteBox
}
]
)
}

try{
await sendPasswordResetEmail(auth,email);

showSiteBox(
"Password Reset Sent",
"A password reset email was sent to "+email+". Check your inbox.",
[
{
text:"OK",
className:"site-box-primary",
action:closeSiteBox
}
]
)
}catch(e){
let m=e.message;

if(e.code==="auth/user-not-found"){
m="No account was found with that email address."
}else if(e.code==="auth/invalid-email"){
m="That email address is not valid."
}else if(e.code==="auth/too-many-requests"){
m="Too many requests. Please wait."
}

showSiteBox(
"Password Reset Failed",
m,
[
{
text:"OK",
className:"site-box-primary",
action:closeSiteBox
}
]
)
}
};

$("logout").onclick=signOutUser;
$("ban-logout").onclick=signOutUser;

// Feedback button is not part of this version; do not create or bind one.

$("back-to-app").onclick=()=>{
videoPageToken++;
try{cleanupVideo();}catch(e){console.error("Video cleanup:",e);}
$("video-view").style.display="none";
$("video-content").innerHTML="";
// Rebuild the complete signed-in masthead, including Moderation,
// My Channel, profile menu, Settings, and Log Out.
showApp();

if(videoReturnToSearch){
// Keep the exact query, filters, sort order, and rendered result cards.
// Avoid restoreCurrentMainTab(), because showHomeTab() clears search.
$("search-area").style.display="block";
$("search-back-btn").style.display="inline-block";
}else{
restoreCurrentMainTab();
}
videoReturnToSearch=false;
};


/* THOVID_CUSTOM_LINK_ROUTER_V1
Public share links use /channel=FIREBASE_CHANNEL_ID and /video=FIREBASE_VIDEO_ID.
Firebase remains the source of truth; this is client-side routing on GitHub Pages. */
const thovidOriginalOpenChannel=openChannel;
const thovidOriginalOpenVideo=openVideo;

function thovidRoutePath(type,id){
return "/"+type+"="+encodeURIComponent(String(id||""));
}
function thovidSetRoute(type,id,replace=false){
if(!id)return;
const path=thovidRoutePath(type,id);
try{
if(location.pathname!==path||location.search||location.hash){
history[replace?"replaceState":"pushState"]({thovidRoute:true,type,id},"",path);
}
}catch(e){console.warn("ThoVid could not update the share URL:",e);}
}
async function thovidCopyShareLink(type,id,button){
const url=location.origin+(type==="forum"?"/forums/group="+encodeURIComponent(String(id).split("/")[0])+"/post="+encodeURIComponent(String(id).split("/")[1]||""):thovidRoutePath(type,id));
try{
if(navigator.clipboard&&window.isSecureContext){
await navigator.clipboard.writeText(url);
}else{
const field=document.createElement("textarea");
field.value=url;
field.style.position="fixed";
field.style.opacity="0";
document.body.appendChild(field);
field.select();
const copied=document.execCommand("copy");
field.remove();
if(!copied)throw new Error("Clipboard access was blocked.");
}
const old=button.textContent;
button.textContent="Link copied!";
setTimeout(()=>{if(button.isConnected)button.textContent=old;},1800);
}catch(e){
showMessage("Copy this link: "+url);
console.warn("ThoVid share link copy failed:",e);
}
}
function thovidAddShareButton(container,type,id){
if(!container||!id)return;
const buttonId=type==="channel"?"thovid-share-channel":"thovid-share-video";
let button=container.querySelector("#"+buttonId);
if(!button){
button=document.createElement("button");
button.id=buttonId;
button.type="button";
button.className="thovid-share-button";
button.textContent="Share";
}
if(type==="video"){
const actions=container.querySelector(".video-actions");
if(actions){const report=actions.querySelector("#report-video-btn");if(report)actions.insertBefore(button,report);else actions.appendChild(button);}
else if(button.parentElement!==container)container.appendChild(button);
}else{
const heading=container.querySelector("#channel-name")?.parentElement?.parentElement||container;
heading.style.position="relative";
button.classList.add("thovid-channel-share");
heading.appendChild(button);
}
button.onclick=()=>thovidCopyShareLink(type,id,button);
}
openChannel=async function(channelId,...args){
if(channelId&&tvGo("channel",thovidRoutePath("channel",channelId)))return;
if(!location.pathname.startsWith(thovidRoutePath("channel",channelId)+"/"))thovidSetRoute("channel",channelId);
const result=await thovidOriginalOpenChannel(channelId,...args);
if($("channel-view"))thovidAddShareButton($("channel-view"),"channel",channelId);
return result;
};
openVideo=async function(video,key,...args){
if(key&&tvGo("watch",thovidRoutePath("video",key)))return;
if(key)thovidSetRoute("video",key,video?.shortStep===true);
const result=await thovidOriginalOpenVideo(video,key,...args);
if(key&&$("video-content"))thovidAddShareButton($("video-content"),"video",key);
return result;
};
function thovidReadIncomingRoute(){
const params=new URLSearchParams(location.search);
let channel=params.get("channel");
let video=params.get("video");
if(!channel&&!video){
const path=decodeURIComponent(location.pathname||"/");
let match=path.match(/^\/channel=(.+)$/);
if(match)channel=match[1];
if(!channel){
match=path.match(/^\/video=(.+)$/);
if(match)video=match[1];
}
if(!channel&&!video){
match=path.match(/^\/(channel|video)\/([^/]+)\/?$/);
if(match){if(match[1]==="channel")channel=match[2];else video=match[2];}
}
}
return channel?{type:"channel",id:channel}:video?{type:"video",id:video}:null;
}
let thovidIncomingRouteHandled=false;
async function thovidOpenIncomingRoute(){
if(thovidIncomingRouteHandled)return;
const route=thovidReadIncomingRoute();
if(!route||!route.id)return;
thovidIncomingRouteHandled=true;
$("auth").style.display="none";
$("app").style.display="none";
$("user-area").style.display="none";
thovidSetRoute(route.type,route.id,true);
try{
if(route.type==="channel"){
await thovidOriginalOpenChannel(route.id);
if($("channel-view").style.display==="block")thovidAddShareButton($("channel-view"),"channel",route.id);
}else{
await thovidOriginalOpenVideo({},route.id);
if($("video-view").style.display==="block")thovidAddShareButton($("video-content"),"video",route.id);
}
}catch(e){
console.error("ThoVid shared page failed to load:",e);
showMessage("Could not open this ThoVid link: "+(e.message||e));
}
}

["back-channel","back-to-app"].forEach(id=>{
const backButton=$(id);
if(backButton){
backButton.addEventListener("click",()=>{
try{history.replaceState({thovidRoute:false},"","/");}catch(e){}
});
}
});
window.addEventListener("popstate",async()=>{
thovidIncomingRouteHandled=false;
if(location.pathname==="/"&&!location.search)return;
if(document.body.dataset.page==="forums"){const r=thovidReadIncomingRoute();if(r?.type==="forums"){thovidForumOpen(r.group,r.post,true);return}}
if(window.thovidNavigationReadRoute?.())return;
const route=thovidReadIncomingRoute();
if(route){await thovidOpenIncomingRoute();return;}
cleanupVideo();
cleanupChannel();
if(currentUser){showApp();}else{
$("channel-view").style.display="none";
$("video-view").style.display="none";
$("auth").style.display="block";
$("app").style.display="block";
loadVideos();
}
});


/* THOVID_FORUMS_V1 */
const thovidForumGroups={
"bugs-and-glitches":"Bugs and glitches",
"feature-requests":"Feature requests",
"questions-and-help":"Questions and help",
"general-discussion":"General discussion",
"video-ideas":"Video ideas",
"creator-support":"Creator support",
"channel-feedback":"Channel feedback",
"livestreams":"Livestreams",
"games":"ThoVid Games",
"premium":"ThoVid Premium",
"site-updates":"Announcements and updates",
"account-help":"Account and login help",
"safety-moderation":"Safety and moderation",
"playlists":"Playlists",
"off-topic":"Off-topic lounge"
};
let thovidForumGroup=null,thovidForumUnsub=null,thovidForumCountsUnsubs=[];
function thovidForumName(){return currentUser?.displayName||currentUser?.email?.split("@")[0]||"ThoVid user";}
async function thovidForumProfile(){
let name=thovidForumName(),avatar="";
if(currentChannelId){try{const snap=await get(ref(db,"channels/"+currentChannelId));const c=snap.val()||{};name=String(c.name||c.username||name);avatar=channelArtworkImageUrl(c,"profile");}catch(e){console.warn("Forum profile lookup:",e);}}
if(name.includes("@"))name="ThoVid user";
return {name,avatar};
}
function thovidForumRole(){return isAdmin?"Developer":isModerator?"Moderator":"Member";}
function thovidForumPath(group,post){return "/forums/group="+encodeURIComponent(group)+(post?"/post="+encodeURIComponent(post):"");}
function tvForumTotals(posts){
const rows=Object.values(posts||{}).filter(p=>p&&typeof p==="object");
const total=rows.reduce((sum,p)=>sum+(Number(p.views)||0),0);
return rows.length.toLocaleString()+(rows.length===1?" post":" posts")+" · "+total.toLocaleString()+" total views";
}
function tvForumCounts(){
const cells=[...document.querySelectorAll("[data-forum-count]")];
for(const el of cells)el.textContent=tvRead("forum-count-"+el.dataset.forumCount,"Loading counts…");
function display(el,posts){
const text=tvForumTotals(posts);el.textContent=text;tvSave("forum-count-"+el.dataset.forumCount,text);
}
const stop=onValue(ref(db,"forums/groups"),snap=>{
const groups=snap.val()||{};
for(const el of cells)display(el,groups[el.dataset.forumCount]?.posts);
},()=>{
if(thovidForumGroup)return;
for(const el of cells)thovidForumCountsUnsubs.push(onValue(ref(db,"forums/groups/"+el.dataset.forumCount+"/posts"),snap=>display(el,snap.val()),()=>el.textContent="Counts unavailable"));
});
thovidForumCountsUnsubs.push(stop);
}
const tvForumSeen=new Set();
async function tvReadPost(group,id){
const key=tvKey("forum:"+group+":"+id);
if(tvForumSeen.has(key))return;
try{if(sessionStorage.getItem(key))return}catch{}
tvForumSeen.add(key);
try{
const result=await runTransaction(ref(db,"forums/groups/"+group+"/posts/"+id+"/views"),n=>(Number(n)||0)+1,{applyLocally:false});
if(!result.committed){tvForumSeen.delete(key);return}
try{sessionStorage.setItem(key,"1")}catch{}
}catch{tvForumSeen.delete(key)}
}
function thovidForumOpen(group=null,post=null,replace=false){
if(tvGo("forums",group?thovidForumPath(group,post):"/forums"))return;
if(!Object.hasOwn(thovidForumGroups,group))group=post=null;
if(post&&!/^[-\w]+$/.test(post))post=null;
cleanupVideo();cleanupVideos();cleanupChannel();cleanupDashboard();
window.thovidClosePanels?.();
$("tv-forum-search").value="";$("tv-bookmarks").checked=false;
if(thovidForumUnsub){thovidForumUnsub();thovidForumUnsub=null;}
thovidForumCountsUnsubs.forEach(unsub=>unsub());thovidForumCountsUnsubs=[];
if(!group)tvForumCounts();
$("forums-groups-back").textContent=post?"← All posts":"← All groups";
$("forums-groups-back").onclick=()=>thovidForumOpen(post?group:null);
$("tv-forum-search").value="";
["auth","app","channel-view","video-view","premium-view","games-view","game-player-view","playlist-view","settings-view","dashboard-view","trendly-view","live-stream-view"].forEach(id=>{const el=$(id);if(el)el.style.display="none";});
$("forums-view").style.display="block";
tvTop("forums-view");
$("forums-groups").style.display=group?"none":"grid";
$("forums-group-page").style.display=group?"block":"none";
thovidForumGroup=group;
if(group){
$("forums-group-title").textContent=thovidForumGroups[group]||"Forum group";
const form=$("forums-post-form");form.style.display=currentUser&&!post?"block":"none";
$("forums-post-list").innerHTML='<p class="empty">Loading posts...</p>';
if(Object.hasOwn(thovidForumGroups,group)){
thovidForumUnsub=onValue(ref(db,"forums/groups/"+group+"/posts"),async snap=>{
const rows=Object.entries(snap.val()||{}).filter(([,p])=>p&&typeof p==="object").sort((a,b)=>Number(b[1].createdAt||0)-Number(a[1].createdAt||0));
const totals=tvForumTotals(snap.val());
tvSave("forum-count-"+group,totals);
$("forums-group-title").textContent=thovidForumGroups[group]+" · "+totals;
const list=$("forums-post-list");
const draft=list.querySelector("textarea")?.value||"";
list.replaceChildren();
if(post&&!rows.some(([id])=>id===post)){list.textContent="This post is unavailable.";return}
if(!rows.length){list.innerHTML='<p class="empty">No posts yet. Start the discussion.</p>';return;}
for(const [postId,p] of rows){
if(post&&post!==postId)continue;
const card=document.createElement("article");card.className="forum-post";card.dataset.postId=postId;
const title=document.createElement("h3");title.textContent=String(p.title||"Untitled post");
const authorLine=document.createElement("div");authorLine.style.cssText="display:flex;align-items:center;gap:7px";
const avatar=document.createElement("img");avatar.loading="lazy";avatar.decoding="async";if(p.authorAvatar)avatar.src=p.authorAvatar;avatar.alt="";avatar.style.cssText="width:32px;height:32px;border-radius:50%;object-fit:cover;background:#ddd";if(!avatar.src)avatar.style.display="none";
const author=document.createElement("strong");author.textContent=String(p.authorName||"ThoVid user");
const role=document.createElement("span");role.className="forum-role";role.textContent=String(p.authorRole||"Member");
const meta=document.createElement("div");meta.className="forum-meta";meta.textContent=(p.createdAt?new Date(Number(p.createdAt)).toLocaleString():"");
meta.textContent+=(meta.textContent?" · ":"")+Number(p.views||0).toLocaleString()+" views · "+Object.keys(p.replies||{}).length+" replies";
const body=document.createElement("p");body.style.whiteSpace="pre-wrap";body.textContent=String(p.body||"");
if(!post){
const link=tvNode("a",title.textContent);link.href=thovidForumPath(group,postId);
link.onclick=e=>{if(e.ctrlKey||e.metaKey||e.shiftKey||e.altKey)return;e.preventDefault();thovidForumOpen(group,postId)};
title.replaceChildren(link);body.className="forum-excerpt";authorLine.append(avatar,author,role);
card.append(title,authorLine,meta,body);
card.onclick=e=>{if(!e.target.closest("a,button")&&!getSelection()?.toString())thovidForumOpen(group,postId)};
list.append(card);continue;
}
void tvReadPost(group,postId);
const votes=p.votes&&typeof p.votes==="object"?p.votes:{};
const voteValues=Object.values(votes);
const likeCount=voteValues.filter(v=>v==="like").length,dislikeCount=voteValues.filter(v=>v==="dislike").length;
const myVote=currentUser?votes[currentUser.uid]||"":"";
const actions=document.createElement("div");actions.className="forum-post-actions";
const like=document.createElement("button");like.type="button";like.textContent="Like ("+likeCount+")";like.setAttribute("aria-pressed",String(myVote==="like"));
const dislike=document.createElement("button");dislike.type="button";dislike.textContent="Dislike ("+dislikeCount+")";dislike.setAttribute("aria-pressed",String(myVote==="dislike"));
const share=document.createElement("button");share.type="button";share.textContent="Share post";
const sendVote=async value=>{if(!currentUser){showMessage("Sign in to like or dislike a forum post.");return;}like.disabled=true;dislike.disabled=true;try{await gameApi("/forums/groups/"+encodeURIComponent(group)+"/posts/"+encodeURIComponent(postId)+"/vote",{method:"POST",body:{vote:value}});}catch(err){showMessage("Could not save your post vote: "+err.message);}finally{like.disabled=false;dislike.disabled=false;}};
like.onclick=()=>sendVote("like");dislike.onclick=()=>sendVote("dislike");share.onclick=()=>thovidCopyShareLink("forum",group+"/"+postId,share);
actions.append(like,dislike,share);
actions.append(tvButton(tvRead("bookmarks").includes(postId)?"Remove bookmark":"Bookmark",b=>{
const list=tvRead("bookmarks"),has=list.includes(postId);tvSave("bookmarks",has?list.filter(x=>x!==postId):[postId,...list]);b.textContent=has?"Bookmark":"Remove bookmark";tvFilterForum();
}));queueMicrotask(tvFilterForum);
authorLine.append(avatar,author,role);card.append(title,authorLine,meta,body,actions);if(currentUser&&(String(p.authorUid||"")===String(currentUser.uid)||isModerator||isAdmin)){const remove=document.createElement("button");remove.type="button";remove.textContent="Delete post";remove.style.cssText="margin-left:6px;padding:6px 10px;cursor:pointer";remove.onclick=async()=>{if(!confirm("Delete this forum post and all its replies? This cannot be undone."))return;remove.disabled=true;remove.textContent="Deleting...";try{await gameApi("/forums/groups/"+encodeURIComponent(group)+"/posts/"+encodeURIComponent(postId),{method:"DELETE"});showMessage("Forum post deleted.");}catch(err){remove.disabled=false;remove.textContent="Delete post";showMessage("Could not delete forum post: "+err.message);}};card.appendChild(remove);}
const repliesBox=document.createElement("div");repliesBox.className="forum-replies";
const replies=Object.entries(p.replies||{}).filter(([,v])=>v&&typeof v==="object").sort((a,b)=>((b[1].authorRole==="Moderator"||b[1].authorRole==="Developer")?1:0)-((a[1].authorRole==="Moderator"||a[1].authorRole==="Developer")?1:0)||Number(a[1].createdAt||0)-Number(b[1].createdAt||0));
for(const [replyId,reply] of replies){
const item=document.createElement("div");item.className="forum-reply"+(["Moderator","Developer"].includes(reply.authorRole)?" forum-staff-reply":"");
const replyHead=document.createElement("div");replyHead.style.cssText="display:flex;align-items:center;gap:7px";
const replyAvatar=document.createElement("img");replyAvatar.src=reply.authorAvatar||"";replyAvatar.alt="";replyAvatar.style.cssText="width:28px;height:28px;border-radius:50%;object-fit:cover;background:#ddd";if(!replyAvatar.src)replyAvatar.style.display="none";
const who=document.createElement("strong");who.textContent=String(reply.authorName||"ThoVid user");
const badge=document.createElement("span");badge.className="forum-role";badge.textContent=String(reply.authorRole||"Member");
replyHead.append(replyAvatar,who,badge);
const when=document.createElement("div");when.className="forum-meta";when.textContent=reply.createdAt?new Date(Number(reply.createdAt)).toLocaleString():"";
const text=document.createElement("p");text.style.whiteSpace="pre-wrap";text.textContent=String(reply.text||"");
item.append(replyHead,when,text);repliesBox.appendChild(item);
}
if(currentUser){
const replyForm=document.createElement("form");replyForm.className="forum-form";
const area=document.createElement("textarea");area.rows=2;area.value=draft;area.maxLength=2000;area.placeholder="Write a reply...";area.required=true;
const send=document.createElement("button");send.type="submit";send.textContent="Reply";replyForm.append(area,send);
replyForm.onsubmit=async e=>{e.preventDefault();const value=area.value.trim();if(!value)return;send.disabled=true;try{await tvPostLimit("post");const rr=push(ref(db,"forums/groups/"+group+"/posts/"+postId+"/replies"));const profile=await thovidForumProfile();area.value="";await set(rr,{text:value,authorUid:currentUser.uid,authorName:profile.name,authorAvatar:profile.avatar,authorRole:thovidForumRole(),createdAt:Date.now()});if(p.authorUid&&p.authorUid!==currentUser.uid){await createNotification(p.authorUid,{title:"New forum reply",message:profile.name+" replied to your post: "+String(p.title||"Forum post"),type:"forum_reply",forumGroup:group,postId:postId});}}catch(err){if(area.isConnected&&!area.value)area.value=value;showMessage("Could not post reply. Check Firebase Database Rules: "+err.message);}finally{send.disabled=false;}};
repliesBox.appendChild(replyForm);
replyForm.prepend(tvButton("Quote post",()=>{area.value="> "+String(p.body||"").slice(0,350).replace(/\n/g,"\n> ")+"\n"+area.value;area.focus()}));
}
card.append(repliesBox);list.appendChild(card);
}
tvFilterForum();
},err=>{$("forums-post-list").textContent="Could not load forum posts: "+err.message;});
}
}
const path=group?thovidForumPath(group,post):"/forums";
try{history[replace||location.pathname===path?"replaceState":"pushState"]({thovidRoute:true,type:"forums",group,post},"",path);}catch(e){console.warn("Forum URL update failed",e);}
}
$("forums-back")?.addEventListener("click",()=>{if(thovidForumUnsub){thovidForumUnsub();thovidForumUnsub=null;}thovidForumCountsUnsubs.forEach(unsub=>unsub());thovidForumCountsUnsubs=[];$("forums-view").style.display="none";history.replaceState({thovidRoute:true,type:"home"},"","/");showApp();});

document.querySelectorAll("[data-forum-group]").forEach(el=>el.addEventListener("click",()=>thovidForumOpen(el.dataset.forumGroup)));

// Keep tab and account URLs shareable when users navigate normally.
const thovidOriginalCloseAuthDialog=closeAuthDialog;
closeAuthDialog=function(...args){thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});return thovidOriginalCloseAuthDialog.apply(this,args);};
const thovidOldOpenGames=openGames,thovidOldOpenPremium=openPremium;
const thovidOldShowChannels=showChannelsTab,thovidOldShowCategories=showCategoriesTab,thovidOldOpenAuth=openAuthDialog;
function thovidPushSimpleRoute(path){try{history.pushState({thovidRoute:true},"",path);}catch(e){console.warn("ThoVid route update:",e);}}
openGames=async function(...args){if(tvGo("games","/games"))return;if(!location.pathname.startsWith("/games"))thovidPushSimpleRoute("/games");return thovidOldOpenGames.apply(this,args);};
openPremium=async function(...args){thovidPushSimpleRoute("/premium");return thovidOldOpenPremium.apply(this,args);};
showChannelsTab=function(...args){thovidPushSimpleRoute("/channels");return thovidOldShowChannels.apply(this,args);};
showCategoriesTab=function(...args){return thovidOldShowCategories.apply(this,args);};
openAuthDialog=function(mode,...args){thovidPushSimpleRoute(mode==="signup"?"/signup":"/login");return thovidOldOpenAuth.call(this,mode,...args);};
$("nav-forums")?.addEventListener("click",()=>thovidForumOpen());
function openWhatsNew(){if(tvGo("whats-new","/whats-new"))return;["auth","app","channel-view","video-view","dashboard-view","settings-view","playlist-view","forums-view","whats-new-view"].forEach(id=>{const el=$(id);if(el)el.style.display="none";});$("search-area").style.display="none";$("user-area").style.display=currentUser?"flex":"none";$("whats-new-view").style.display="block";thovidSetSimpleUrl("/whats-new",true,{thovidRoute:true,type:"whats-new"});}
$("nav-whats-new")?.addEventListener("click",openWhatsNew);
$("whats-new-back")?.addEventListener("click",()=>{ $("whats-new-view").style.display="none";thovidShowHomeAndClearRoute();});
const thovidOriginalOpenDashboard=openDashboard;
openDashboard=async function(...args){thovidSetSimpleUrl("/studios",false,{thovidRoute:true,type:"studios"});return thovidOriginalOpenDashboard.apply(this,args);};
const thovidOriginalCloseDashboard=closeDashboard;
closeDashboard=async function(...args){thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});return thovidOriginalCloseDashboard.apply(this,args);};
const thovidOriginalOpenStudioPage=openStudioPage;
openStudioPage=function(page,...args){if(["overview","videos","editor","analytics","playlists","drafts","scheduled","ads","profile"].includes(page))thovidSetSimpleUrl(page==="overview"?"/studios":"/studios/"+page,false,{thovidRoute:true,type:"studios",tab:page});return thovidOriginalOpenStudioPage.call(this,page,...args);};


// Central route helpers: URLs always describe the visible page, never the previous page.
function thovidSetSimpleUrl(path,replace=false,state={thovidRoute:true}){
try{history[replace?"replaceState":"pushState"](state,"",path);}catch(e){console.warn("ThoVid URL update failed:",e);}
}
function thovidShowHomeAndClearRoute(){
if(thovidForumUnsub){thovidForumUnsub();thovidForumUnsub=null;}
thovidForumCountsUnsubs.forEach(unsub=>unsub());thovidForumCountsUnsubs=[];
const forum=$("forums-view");if(forum)forum.style.display="none";
thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});
if(currentUser)showApp();else showAuth();
showHomeTab();
}
$("nav-home")?.addEventListener("click",()=>thovidShowHomeAndClearRoute());
$("forums-back")?.addEventListener("click",thovidShowHomeAndClearRoute);
// Search links: /search=apple (channel searches preserve their mode in the query string).
const thovidOriginalSearchSite=searchSite;
searchSite=async function(...args){
const term=$("search-box")?.value?.trim()||"";
if(term){
const mode=$("search-mode")?.value||"videos";
const sort=$("search-sort").value
const path=tvSearchPath(term,mode,sort)
if(tvSeparateSearch()){
 const dest=new URL(path,location.origin)
 dest.searchParams.set("route",dest.pathname)
 location.assign("/index.html?"+dest.searchParams)
 return
}
if(path!==location.pathname+location.search)thovidSetSimpleUrl(path,false,{thovidRoute:true,type:"search",term,mode});
}else{
if(tvSeparateSearch()){$("search-box").focus();tvReady();return}
thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});
}
return thovidOriginalSearchSite.apply(this,args);
};
// Restore the exact search on direct links and browser back/forward.
function thovidOpenSearchRoute(route){
const box=$("search-box"),mode=$("search-mode");
if(!box||!mode)return;
showApp();
box.value=route.term||"";
mode.value=route.mode==="channels"?"channels":"videos";
box.placeholder=mode.value==="channels"?"Search channel names or usernames":"Search videos";
const sort=$("search-sort")
sort.value=new URLSearchParams(location.search).get("sort")||"relevance"
if(!sort.value)sort.value="relevance"
return thovidOriginalSearchSite();
}


$("forums-post-form")?.addEventListener("submit",async e=>{e.preventDefault();if(!currentUser)return showMessage("Sign in to create a forum post.");const title=$("forums-post-title").value.trim(),body=$("forums-post-body").value.trim();if(!title||!body)return;const btn=$("forums-post-form").querySelector('button[type="submit"]');btn.disabled=true;try{await tvPostLimit("post");const post=push(ref(db,"forums/groups/"+thovidForumGroup+"/posts"));const profile=await thovidForumProfile();await set(post,{title,body,authorUid:currentUser.uid,authorName:profile.name,authorAvatar:profile.avatar,authorRole:thovidForumRole(),createdAt:Date.now(),replies:{}});$("forums-post-title").value="";$("forums-post-body").value="";}catch(err){showMessage("Could not publish post. Check Firebase Database Rules: "+err.message);}finally{btn.disabled=false;}});

/* Extend clean GitHub Pages URLs without disturbing existing channel/video routing. */
const thovidBaseReadRoute=thovidReadIncomingRoute;
thovidReadIncomingRoute=function(){
const params=new URLSearchParams(location.search);
const rawPath=params.get("route")||location.pathname||"/";
let path=rawPath;
try{path=decodeURIComponent(rawPath)}catch(routeDecodeError){console.warn("ThoVid route decode:",routeDecodeError);}
const categoryMatch=path.match(/^\/(?:categories|catogrie|category)=([^/]+)\/?$/);
if(categoryMatch){let slug=categoryMatch[1].toLowerCase();const aliases={"doucmenty":"documentary","documentry":"documentary","vlog":"vlogs"};slug=aliases[slug]||slug;const category=slug==="all"?"all":slug==="vlogs"?"Vlogs":slug.replace(/-/g," ").replace(/\b\w/g,c=>c.toUpperCase());return {type:"category",category};}
let m=path.match(/^\/channel=([^/]+)(?:\/(playlist|communitypost))?\/?$/);
if(m){let id=m[1];try{id=decodeURIComponent(id)}catch{}return {type:"channel",id,subpage:m[2]||""};}
m=path.match(/^\/(?:video|shorts?)[=/]([^/]+)\/?$/);if(m){let id=m[1];try{id=decodeURIComponent(id)}catch{}return {type:"video",id};}
m=path.match(/^\/forums(?:\/group=([^/]+))?(?:\/post=([^/]+))?\/?$/);
if(m){let group=m[1]||null,post=m[2]||null;try{group=group&&decodeURIComponent(group);post=post&&decodeURIComponent(post)}catch{}return {type:"forums",group,post};}
m=rawPath.match(/^\/search=(.*)$/);if(m){let term=m[1];try{term=decodeURIComponent(term)}catch{}return {type:"search",term,mode:params.get("mode")||"videos"};}
if(path==="/live/create"||path==="/live/create/")return {type:"live",id:null};
m=path.match(/^\/live(?:=([^/]+))?\/?$/);if(m){let id=m[1]||null;try{id=id&&decodeURIComponent(id)}catch{}return {type:"live",id};}
const normalized=path.replace(/\/$/,"");
const simple={"/community":"community","/shorts":"shorts","/games":"games","/thovidgame":"games","/thovid-game":"games","/premium":"premium","/channels":"channels","/categories":"categories","/login":"login","/signup":"signup","/settings":"settings","/studios":"studios","/trendly":"trendly","/whats-new":"whats-new"};
if(simple[normalized])return {type:simple[normalized]};
m=normalized.match(/^\/studios\/(overview|videos|editor|analytics|playlists|drafts|scheduled|profile|ads)$/);
if(m)return {type:"studios",tab:m[1]};
if(params.get("channel"))return {type:"channel",id:params.get("channel")};
if(params.get("video"))return {type:"video",id:params.get("video")};
if(params.get("live"))return {type:"live",id:params.get("live")};
return null;
};

thovidOpenIncomingRoute=async function(){
if(thovidIncomingRouteHandled)return;
if(document.body.dataset.page==="whats-new"&&location.pathname==="/whats-new"){
thovidIncomingRouteHandled=true;openWhatsNew();window.tvLoadWiki();return;
}
const customRoute=window.thovidNavigationReadRoute?.();
if(customRoute&&window.thovidNavigationOpenRoute?.(customRoute)){thovidIncomingRouteHandled=true;return;}
const route=thovidReadIncomingRoute();if(!route)return;
thovidIncomingRouteHandled=true;
try{
// Convert GitHub Pages' temporary ?route= fallback into the clean page URL.
// This covers videos, channels, and every supported custom page, so the
// browser address bar itself can be copied and shared.
const incomingParams=new URLSearchParams(location.search);
const fallbackPath=incomingParams.get("route");
if(fallbackPath){
incomingParams.delete("route");
let canonicalPath=fallbackPath;
try{canonicalPath=decodeURIComponent(fallbackPath)}catch{}
const remainingQuery=incomingParams.toString();
const canonicalUrl=canonicalPath+(remainingQuery?"?"+remainingQuery:"")+location.hash;
history.replaceState({thovidRoute:true,type:route.type,id:route.id||null},"",canonicalUrl);
}
if((route.type==="channel"||route.type==="video")&&route.id){
const cleanPath=thovidRoutePath(route.type,route.id)+(route.subpage?"/"+route.subpage:"");
if(location.pathname!==cleanPath||location.search||location.hash){
history.replaceState({thovidRoute:true,type:route.type,id:route.id},"",cleanPath);
}
}
if(route.type==="channel"&&route.id){$("forums-view").style.display="none";$("auth").style.display="none";$("app").style.display="none";$("user-area").style.display="none";await openChannel(route.id);if(route.subpage){const tab=route.subpage==="playlist"?"playlists":"community";document.querySelector('[data-channel-tab="'+tab+'"]')?.click();}return;}
if(route.type==="video"&&route.id){$("auth").style.display="none";$("app").style.display="none";$("user-area").style.display="none";const first=tvReadFeed();
if(first.entry===route.id&&first.ids.includes(route.id)&&tvShortTime().used<600000){
tvRememberShorts(first.ids);
await tvAdvance(first.ids,route.id,1,null);
}else await openVideo({id:route.id},route.id);
return;}
if(route.type==="shorts"){await tvEnterShorts();return;}
if(route.type==="forums"){thovidForumOpen(route.group,route.post,true);return;}
if(route.type==="whats-new"){openWhatsNew();return;}
if(route.type==="search"){thovidOpenSearchRoute(route);return;}
if(route.type==="live"){if(!currentUser){openAuthDialog("login");return;}thovidOpenLive(route.id||null);return;}
if(route.type==="games"){if(tvGo("games","/games"))return;await thovidOldOpenGames();return;}
if(route.type==="premium"){if(!currentUser){openAuthDialog("login");return;}await thovidOldOpenPremium();return;}
if(route.type==="category"){showApp();showCategoriesTab(route.category||"all");return;}
if(route.type==="channels"){showApp();thovidOldShowChannels();return;}
if(route.type==="categories"){showApp();thovidOldShowCategories();return;}
if(route.type==="studios"){if(!currentUser){openAuthDialog("login");return;}await openDashboard();if(route.tab)openStudioPage(route.tab);return;}
if(route.type==="trendly"){if(!currentUser){openAuthDialog("login");return;}await openTrendly();return;}
if(route.type==="settings"){if(!currentUser){showApp();openAuthDialog("login");return;}await openSettings();return;}
if(route.type==="login"||route.type==="signup"){showApp();openAuthDialog(route.type);return;}
}catch(e){console.error("ThoVid direct route failed:",e);showMessage("Could not open this ThoVid link: "+(e.message||e));}
};


onAuthStateChanged(
auth,
async user=>{
// Ignore a stale null callback if Firebase has already restored a newer signed-in user.
// This prevents an out-of-order auth notification from replacing the signed-in homepage.
if(!user&&auth.currentUser)user=auth.currentUser;
// Preserve a deep link while Firebase restores an existing signed-in session.
// closeAuthDialog() below normally clears the URL, which previously erased
// /?route=/video=... before the route could be opened.
const thovidAuthReturnUrl=location.pathname+location.search+location.hash;
const thovidAuthReturnRoute=thovidReadIncomingRoute();
if(!user){
stopNotifications();
if(window.thovidScheduleTimer){clearInterval(window.thovidScheduleTimer);window.thovidScheduleTimer=null;}

currentUser=null;
tvChannelCache.clear();tvSettings();
currentChannelId=null;
isPremium=false;
premiumStatusKnown=true;
premiumInfo=null;
updatePremiumPresentation();
isAdmin=false;
isModerator=false;
$("admin-open-btn").style.display="none";
$("moderation-btn").style.display="none";
$("balloons-btn").style.display="none";
$("admin-panel").style.display="none";

cleanupDashboard();
cleanupVideos();
cleanupVideo();
cleanupChannel();

showAuth();
applySavedTheme("light");

/* Public browsing is initialized independently of Firebase Authentication. */
try{
loadVideos();
thovidDirectory();
refreshModerationState();
setTimeout(()=>{void thovidOpenIncomingRoute();},0);
}catch(guestError){
console.error("ThoVid guest initialization:",guestError);
$("recommendations").innerHTML='<p class="empty">Could not load public videos. Check Firebase Realtime Database read rules.</p>';
}
return
}

currentUser=user;
tvChannelCache.clear();tvSettings();tvSyncBlocks();
premiumStatusKnown=false;
updatePremiumPresentation();

// Firebase Authentication has succeeded. Show the site immediately; profile,
// notifications, moderator checks and channel lookups must not hold the login UI.
closeAuthDialog();
setAuthLoading(false);
showApp();
if(document.body.dataset.page==="index"&&!["channel","video","games","game"].includes(thovidAuthReturnRoute?.type))loadVideos();
// A successful sign-in must not restore the /login or /signup route.
// Doing so lets the delayed route handler reopen the authentication dialog
// after Firebase has already authenticated the user.
if(thovidAuthReturnRoute && thovidAuthReturnRoute.type!=="login" && thovidAuthReturnRoute.type!=="signup"){
try{history.replaceState({thovidRoute:true,...thovidAuthReturnRoute},"",thovidAuthReturnUrl);}
catch(routeRestoreError){console.warn("ThoVid could not restore the incoming link:",routeRestoreError);}
}else if(thovidAuthReturnRoute){
try{history.replaceState({thovidRoute:true,type:"home"},"","/");}
catch(routeClearError){console.warn("ThoVid could not clear the completed authentication route:",routeClearError);}
}

// Premium and account setup run in the background, independently of video browsing.
void refreshPremiumStatus().catch(error=>console.warn("Premium status refresh:",error.message));
const authUid=user.uid;
// Route media and public community pages as soon as authentication resolves.
if(["watch","community","forums","whats-new"].includes(document.body.dataset.page))void thovidOpenIncomingRoute();
void (async()=>{
try{
await Promise.all([
update(ref(db,"users/"+authUid),{email:user.email||""}),
ensureNotificationsFolder(authUid)
]);
if(!currentUser||currentUser.uid!==authUid)return;
const birthSnap=await get(ref(db,"users/"+authUid));
if(!currentUser||currentUser.uid!==authUid)return;
const birthAccount=birthSnap.val()||{};
applySavedTheme(birthAccount.theme||"light");
if(!birthAccount.birthDate)showBirthDatePrompt();
}catch(error){
console.warn("ThoVid background account initialization:",error);
}
if(!currentUser||currentUser.uid!==authUid)return;
startNotifications(authUid);
startModerationNotices(authUid);
void publishDueScheduledVideos();
if(window.thovidScheduleTimer)clearInterval(window.thovidScheduleTimer);
window.thovidScheduleTimer=setInterval(publishDueScheduledVideos,30000);
try{
await Promise.all([refreshModerationState(),checkChannel()]);
if(!currentUser||currentUser.uid!==authUid)return;
await loadProfileButton();
await showCreatorVideoBanNotice();
setTimeout(()=>{void thovidOpenIncomingRoute();},0);
}catch(error){
console.error("ThoVid background sign-in setup:",error);
if(currentUser?.uid===authUid&&thovidAuthReturnRoute)void thovidOpenIncomingRoute();
if(currentUser?.uid===authUid){
$("channel-info").textContent="Could not fully load your channel. Refresh to retry.";
showMessage("Signed in, but some account details could not load: "+(error.message||error));
}
}
})();
});


$("studio-profile-save")?.addEventListener("click",async()=>{
if(!currentUser||!currentChannelId)return showMessage("You must have a channel.");
const name=$("studio-profile-name").value.trim();
const username=$("studio-profile-username").value.trim().replace(/^@+/,"").toLowerCase();
const description=$("studio-profile-description").value.trim();
if(!name||name.length>60)return showMessage("Enter a channel name of 1–60 characters.");
if(!/^[a-z0-9_]{3,30}$/.test(username))return showMessage("Username must be 3–30 characters using letters, numbers, or underscores.");
if(description.length>5000)return showMessage("Description is too long.");
try{
const allChannelsSnap=await get(ref(db,"channels"));
const usernameTaken=Object.entries(allChannelsSnap.val()||{}).some(([id,c])=>id!==currentChannelId&&String(c?.username||"").toLowerCase()===username);
if(usernameTaken)return showMessage("That username is already taken. Choose another one.");
await update(ref(db,"channels/"+currentChannelId),{name,username,description});
await update(ref(db,"users/"+currentUser.uid),{channelName:name,channelUsername:username});
await loadProfileButton();
showMessage("Channel name, username, and description saved. Profile picture and banner are managed with the upload buttons above.");
}catch(e){showMessage("Could not save channel profile: "+e.message);}
});


function parseVideoChapters(description){
const chapters=[];
const lines=String(description||"").split(/\r?\n/);
for(const line of lines){
const match=line.trim().match(/^(\d{1,2}:)?(\d{1,2}):([0-5]\d)\s+(.+)$/);
if(!match)continue;
const hours=match[1]?Number(match[1].slice(0,-1)):0;
const minutes=Number(match[2]);
const seconds=Number(match[3]);
const label=match[4].trim();
const total=hours*3600+minutes*60+seconds;
if(!label||!Number.isFinite(total))continue;
if(chapters.length&&total<=chapters[chapters.length-1].time)continue;
chapters.push({time:total,label});
}
if(chapters.length&&chapters[0].time>0)chapters.unshift({time:0,label:"Start"});return chapters.length>=2?chapters:[];
}

function createVideoChapters(description,player){
const chapters=parseVideoChapters(description);
if(!chapters.length)return null;
const section=document.createElement("section");
section.className="video-chapters";
const activeChapter=tvNode("strong")
section.append(activeChapter)
const paint=()=>{
const i=chapters.findLastIndex(c=>c.time<=player.currentTime)
if(i<0||activeChapter.dataset.index===String(i))return
activeChapter.dataset.index=i
activeChapter.textContent=chapters[i].label
section.querySelectorAll("button").forEach((b,j)=>b.setAttribute("aria-current",String(i===j)))
}
player.addEventListener("timeupdate",paint);queueMicrotask(paint)
const heading=document.createElement("h3");
heading.textContent="Chapters";
section.appendChild(heading);
chapters.forEach(chapter=>{
const button=document.createElement("button");
button.type="button";
button.className="video-chapter-button";
const time=document.createElement("span");
time.className="video-chapter-time";
const mm=Math.floor(chapter.time/60);
const ss=String(chapter.time%60).padStart(2,"0");
time.textContent=mm+":"+ss;
const label=document.createElement("span");
label.textContent=chapter.label;
button.append(time,label);
button.addEventListener("click",()=>{
if(!Number.isFinite(player.duration)||chapter.time>player.duration){
showMessage("This chapter timestamp is outside the video duration.");
return;
}
player.currentTime=chapter.time;
player.play().catch(()=>{});
});
section.appendChild(button);
});
return section;
}

function formatWatchTime(seconds){
const total=Math.max(0,Math.floor(Number(seconds)||0));
const hours=Math.floor(total/3600);
const minutes=Math.floor((total%3600)/60);
if(hours)return hours.toLocaleString()+"h "+minutes+"m";
if(minutes)return minutes+"m";
return total+"s";
}

function startVideoWatchTracking(player,videoId){
let start=true
const source=["Home","Channel","Search","Suggested","Other"].includes(window.tvEntrySource)?window.tvEntrySource:"Shared link"
window.tvEntrySource="Suggested"
const saveSample=amount=>{
 if(tvRead("paused",false))return
 const history=getRecommendationHistory(),item=history.find(x=>x.id===videoId)
 if(item){item.seconds=(item.seconds||0)+amount;try{localStorage.setItem("thovid_recommendation_history",JSON.stringify(history))}catch{}}
 if(currentUser){void tvStudio("watch",{id:videoId,source,seconds:Math.min(amount,60),start}).catch(()=>{});start=false}
}
let lastTime=null;
let pendingSeconds=0;
let flushing=false;
let closed=false;
const flush=async()=>{
if(flushing||pendingSeconds<1)return;
const amount=Math.floor(pendingSeconds);
if(amount<1)return;
pendingSeconds-=amount;saveSample(amount);if(!currentUser)return;
flushing=true;
try{
await runTransaction(ref(db,"videos/"+videoId),video=>{
if(!video)return video;
video.watchSeconds=Number(video.watchSeconds||0)+amount;
return video;
});
}catch(error){
pendingSeconds+=amount;
console.warn("Could not save watch statistics:",error);
}finally{flushing=false}
};
const onPlaying=()=>{lastTime=Number(player.currentTime)||0};
const onTimeUpdate=()=>{
const now=Number(player.currentTime)||0;
if(lastTime!==null){
const delta=now-lastTime;
if(delta>0&&delta<=3&&!player.seeking&&!player.paused)pendingSeconds+=delta;
}
lastTime=now;
if(pendingSeconds>=15)void flush();
};
const onPause=()=>{lastTime=null;void flush()};
const onEnded=()=>{lastTime=null;void flush()};
player.addEventListener("playing",onPlaying);
player.addEventListener("timeupdate",onTimeUpdate);
player.addEventListener("pause",onPause);
player.addEventListener("ended",onEnded);
return ()=>{
if(closed)return;
closed=true;
lastTime=null;
player.removeEventListener("playing",onPlaying);
player.removeEventListener("timeupdate",onTimeUpdate);
player.removeEventListener("pause",onPause);
player.removeEventListener("ended",onEnded);
void flush();
};
}

function playlistVideoIds(playlist){
const raw=playlist?.videoIds;
if(Array.isArray(raw))return raw.map(String).filter(Boolean);
if(raw&&typeof raw==="object")return Object.keys(raw).filter(key=>raw[key]).map(String);
return [];
}

function channelPlaylistPath(channelId,visibility="public",ownerUid=currentUser?.uid){
if(visibility==="private"){
if(!ownerUid)throw new Error("The playlist owner is not signed in.");
return "users/"+ownerUid+"/privateChannelPlaylists/"+channelId;
}
return "channelPlaylists/"+channelId;
}

async function loadChannelPlaylistRecords(channelId){
const publicSnap=await get(ref(db,channelPlaylistPath(channelId,"public")));
const records={};
Object.entries(publicSnap.val()||{}).forEach(([id,playlist])=>{
if(playlist?.kind==="series")return;
records["public:"+id]={...playlist,_playlistId:id,_visibility:"public"};
});
if(currentUser&&currentChannelId===channelId){
const privateSnap=await get(ref(db,channelPlaylistPath(channelId,"private")));
Object.entries(privateSnap.val()||{}).forEach(([id,playlist])=>{
records["private:"+id]={...playlist,_playlistId:id,_visibility:"private"};
});
}
return records;
}

async function openPlaylistEditor(playlistId=null){
if(!currentUser||!currentChannelId)return showMessage("You must have a channel.");
const path=channelPlaylistPath(currentChannelId);
let existing=null;
let originalVisibility="public";
let rawPlaylistId=null;
if(playlistId){
const split=String(playlistId).split(":");
originalVisibility=split[0]==="private"?"private":"public";
rawPlaylistId=split.slice(1).join(":");
const snap=await get(ref(db,channelPlaylistPath(currentChannelId,originalVisibility)+"/"+rawPlaylistId));
if(!snap.exists())return showMessage("This playlist could not be found.");
existing=snap.val()||{};
if(existing.ownerId!==currentUser.uid)return showMessage("You can only edit your own playlists.");
}
const videosSnap=await get(ref(db,"videos"));
const ownVideos=Object.entries(videosSnap.val()||{}).filter(([id,v])=>v&&v.ownerId===currentUser.uid&&!v.terminated);
const box=document.createElement("div");
box.className="site-box upload-video-box";
const heading=document.createElement("div");
heading.className="site-box-title";
heading.textContent=playlistId?"Edit Playlist":"Create Playlist";
const name=document.createElement("input");
name.maxLength=80;
name.placeholder="Playlist name";
name.value=existing?.name||"";
const description=document.createElement("textarea");
description.maxLength=1000;description.rows=3;description.placeholder="Playlist description (optional)";description.value=existing?.description||"";description.style.width="100%";
const visibilityLabel=document.createElement("label");
visibilityLabel.textContent="Visibility";
const visibility=document.createElement("select");
visibility.innerHTML='<option value="public">Public — anyone can see it</option><option value="private">Private — only you can see it</option>';
visibility.value=existing?.visibility==="private"?"private":"public";
const videosHeading=document.createElement("h3");
videosHeading.textContent="Add videos";
const videoChoices=document.createElement("div");
videoChoices.style.maxHeight="240px";
videoChoices.style.overflowY="auto";
videoChoices.style.border="1px solid #ddd";
videoChoices.style.padding="7px";
const selected=new Set(playlistVideoIds(existing));
if(!ownVideos.length){
videoChoices.textContent="Upload a video before adding it to a playlist.";
}else{
ownVideos.forEach(([id,video])=>{
const label=document.createElement("label");
label.style.display="flex";
label.style.alignItems="center";
label.style.gap="7px";
label.style.padding="5px";
const check=document.createElement("input");
check.type="checkbox";
check.value=id;
check.checked=selected.has(id);
const textNode=document.createElement("span");
textNode.textContent=video.title||"Untitled video";
label.append(check,textNode);
const moveUp=document.createElement("button");moveUp.type="button";moveUp.textContent="↑";moveUp.title="Move video up";moveUp.style.marginLeft="auto";
const moveDown=document.createElement("button");moveDown.type="button";moveDown.textContent="↓";moveDown.title="Move video down";
moveUp.onclick=event=>{event.preventDefault();event.stopPropagation();const previous=label.previousElementSibling;if(previous)videoChoices.insertBefore(label,previous);};
moveDown.onclick=event=>{event.preventDefault();event.stopPropagation();const next=label.nextElementSibling;if(next)videoChoices.insertBefore(next,label);};
label.append(moveUp,moveDown);
videoChoices.appendChild(label);
});
}
const buttons=document.createElement("div");
buttons.className="site-box-buttons";
const cancel=document.createElement("button");
cancel.textContent="Cancel";
cancel.onclick=closeSiteBox;
const save=document.createElement("button");
save.className="site-box-primary";
save.textContent="Save Playlist";
save.onclick=async()=>{
const playlistName=name.value.trim();
if(!playlistName)return showMessage("Enter a playlist name.");
if(playlistName.length>80)return showMessage("Playlist names must be 80 characters or fewer.");
const videoIds=Array.from(videoChoices.querySelectorAll('input[type="checkbox"]:checked')).map(input=>input.value);
save.disabled=true;
try{
const targetPath=channelPlaylistPath(currentChannelId,visibility.value);
const targetRef=playlistId?ref(db,targetPath+"/"+rawPlaylistId):push(ref(db,targetPath));
const record={
name:playlistName,
description:description.value.trim().slice(0,1000),
visibility:visibility.value==="private"?"private":"public",
videoIds,
ownerId:currentUser.uid,
updatedAt:Date.now(),
createdAt:existing?.createdAt||Date.now()
};
await set(targetRef,record);
if(playlistId&&originalVisibility!==visibility.value){
await set(ref(db,channelPlaylistPath(currentChannelId,originalVisibility)+"/"+rawPlaylistId),null);
}
closeSiteBox();
await loadStudioPlaylists();
showMessage("Playlist saved.");
}catch(error){
save.disabled=false;
showMessage("Could not save playlist: "+error.message);
}
};
buttons.append(cancel,save);
box.append(heading,name,description,visibilityLabel,visibility,videosHeading,videoChoices,buttons);
$("site-box-container").innerHTML="";
$("site-box-container").appendChild(box);
$("site-box-container").style.display="flex";
}

async function loadStudioPlaylists(){
const list=$("studio-playlist-list");
if(!list||!currentUser||!currentChannelId)return;
list.textContent="Loading playlists...";
try{
const playlists=await loadChannelPlaylistRecords(currentChannelId);
const entries=Object.entries(playlists).filter(([id,p])=>p&&p.ownerId===currentUser.uid);
list.innerHTML="";
if(!entries.length){
list.innerHTML='<p class="empty">You have not created any channel playlists yet.</p>';
return;
}
entries.sort((a,b)=>Number(b[1].updatedAt||0)-Number(a[1].updatedAt||0));
entries.forEach(([id,playlist])=>{
const card=document.createElement("div");
card.className="studio-playlist-card";
const title=document.createElement("strong");
title.textContent=playlist.name||"Untitled Playlist";
const meta=document.createElement("div");
meta.className="playlist-meta";
meta.textContent=(playlist.visibility==="private"?"Private":"Public")+" · "+playlistVideoIds(playlist).length+" videos";
const edit=document.createElement("button");
edit.textContent="Edit";
edit.onclick=()=>openPlaylistEditor(id).catch(error=>showMessage("Could not open playlist: "+error.message));
const remove=document.createElement("button");
remove.textContent="Delete";
remove.onclick=()=>showSiteBox("Delete Playlist","Delete this playlist? The videos themselves will not be deleted.",[
{text:"Cancel",action:closeSiteBox},
{text:"Delete",className:"site-box-danger",action:async()=>{
try{
const parts=String(id).split(":");
const visibility=parts[0]==="private"?"private":"public";
const rawId=parts.slice(1).join(":");
await set(ref(db,channelPlaylistPath(currentChannelId,visibility)+"/"+rawId),null);
closeSiteBox();await loadStudioPlaylists();showMessage("Playlist deleted.");
}
catch(error){showMessage("Could not delete playlist: "+error.message)}
}}
]);
card.append(title,meta,edit,remove);
list.appendChild(card);
});
}catch(error){
console.error("Studio playlists:",error);
list.innerHTML='<p class="empty">Could not load playlists.</p>';
showMessage("Could not load playlists: "+error.message);
}
}

async function loadPublicChannelPlaylists(channelId){
const list=$("channel-playlists-list");
if(!list)return;
list.innerHTML='<p class="empty">Loading playlists...</p>';
try{
const [channelSnap,videoSnap]=await Promise.all([
get(ref(db,"channels/"+channelId)),
get(ref(db,"videos"))
]);
const channel=channelSnap.val()||{};
const isOwner=currentUser?.uid===channel.ownerId;
const publicSnap=await get(ref(db,channelPlaylistPath(channelId,"public")));
const records={};
Object.entries(publicSnap.val()||{}).forEach(([id,p])=>p?.kind!=="series"&&(records["public:"+id]={...p,_visibility:"public",_playlistId:id}));
if(isOwner){
const privateSnap=await get(ref(db,channelPlaylistPath(channelId,"private",channel.ownerId)));
Object.entries(privateSnap.val()||{}).forEach(([id,p])=>records["private:"+id]={...p,_visibility:"private",_playlistId:id});
}
const entries=Object.entries(records);
list.innerHTML="";
if(!entries.length){
list.innerHTML='<p class="empty">No public playlists yet.</p>';
return;
}
const allVideos=videoSnap.val()||{};
entries.sort((a,b)=>Number(b[1].updatedAt||0)-Number(a[1].updatedAt||0));
entries.forEach(([id,playlist])=>{
const card=document.createElement("div");
card.className="channel-playlist-card";
const title=document.createElement("strong");
title.textContent=playlist.name||"Untitled Playlist";
const meta=document.createElement("div");
meta.className="playlist-meta";
meta.textContent=playlistVideoIds(playlist).length+" videos"+(playlist._visibility==="private"?" · Private":"");
card.append(title,meta);
card.addEventListener("click",()=>{
list.innerHTML="";
const back=document.createElement("button");
back.textContent="Back to Playlists";
back.onclick=()=>loadPublicChannelPlaylists(channelId);
const heading=document.createElement("h3");
heading.textContent=playlist.name||"Untitled Playlist";
const description=document.createElement("p");description.className="playlist-meta";description.textContent=String(playlist.description||"");
const videoList=document.createElement("div");
videoList.className="playlist-video-list";
const ids=playlistVideoIds(playlist);
let count=0;
ids.forEach(videoId=>{
const video=allVideos[videoId];
if(!video||video.terminated||(video.banned&&banIsActive(video.ban)))return;
if(video.ownerId!==channel.ownerId)return;
videoList.appendChild(createVideoElement(video,videoId));
count++;
});
if(!count)videoList.innerHTML='<p class="empty">This playlist does not have any available videos.</p>';
list.append(back,heading,description,videoList);
});
list.appendChild(card);
});
}catch(error){
console.warn("Channel playlists could not be read. Check the channelPlaylists Firebase read rule:",error);
list.innerHTML='<p class="empty">Could not load playlists. The channel playlist database permissions need to allow public reading.</p>';
}
}

async function loadUploadPlaylistChoices(container){
if(!container||!currentChannelId||!currentUser)return;
try{
const playlists=await loadChannelPlaylistRecords(currentChannelId);
const entries=Object.entries(playlists).filter(([id,p])=>p&&p.ownerId===currentUser.uid);
container.innerHTML="";
if(!entries.length){
container.textContent="No channel playlists yet. You can create one in ThoVid Studio.";
return;
}
entries.forEach(([id,playlist])=>{
const label=document.createElement("label");
label.style.display="flex";
label.style.alignItems="center";
label.style.gap="7px";
label.style.padding="4px 0";
const check=document.createElement("input");
check.type="checkbox";
check.className="upload-playlist-choice";
check.value=id;
const textNode=document.createElement("span");
textNode.textContent=playlist.name||"Untitled Playlist";
label.append(check,textNode);
container.appendChild(label);
});
}catch(error){
container.textContent="Could not load playlists. You can still publish without selecting one.";
console.warn("Upload playlist choices:",error);
}
}

async function addVideoToSelectedPlaylists(videoId,playlistIds){
for(const playlistId of playlistIds){
const parts=String(playlistId).split(":");
const visibility=parts[0]==="private"?"private":"public";
const rawId=parts.slice(1).join(":");
const playlistRef=ref(db,channelPlaylistPath(currentChannelId,visibility)+"/"+rawId);
try{
await runTransaction(playlistRef,playlist=>{
if(!playlist||playlist.ownerId!==currentUser.uid)return playlist;
const ids=playlistVideoIds(playlist);
if(!ids.includes(videoId))ids.push(videoId);
playlist.videoIds=ids;
playlist.updatedAt=Date.now();
return playlist;
});
}catch(error){
console.warn("Could not add video to playlist "+playlistId,error);
}
}
}


const THOVID_AD_PRICES={5:0.25,10:0.50,15:0.75,20:1.00};
let thovidAdVideoCache={};
async function thovidAdApi(path,body){
if(path==="/thovid-ads/request"&&body?.inPlayer||path==="/thovid-ads/admin-activate"&&body?.playerRequest)return tvRequest(path,body);
return premiumApi(path,body);
}
async function loadThoVidAdsStudio(){
const select=document.getElementById("thovid-ad-video");
const status=document.getElementById("thovid-ad-status");
if(!currentUser||!currentChannelId||!select)return;
if(status)status.textContent="";
try{
const snap=await get(ref(db,"videos"));
const rows=Object.entries(snap.val()||{}).filter(([,v])=>v&&v.ownerId===currentUser.uid&&!v.terminated&&!v.scheduledAt);
thovidAdVideoCache=Object.fromEntries(rows);
select.replaceChildren();
if(!rows.length){select.add(new Option("You have no published videos yet",""));} 
else {select.add(new Option("Choose a video",""));rows.forEach(([id,v])=>select.add(new Option(String(v.title||"Untitled video"),id)));}
const admin=document.getElementById("thovid-ad-admin");
if(admin&&String(currentUser.email||"").toLowerCase()==="thomaxthan4@gmail.com"){
admin.style.display="block";
await loadThoVidAdAdmin();
}else if(admin){admin.style.display="none";}
await loadThoVidAdRequests();
}catch(error){if(status)status.textContent="Could not load your videos: "+error.message;}
}
async function submitThoVidAdRequest(){
const status=document.getElementById("thovid-ad-status");
const videoId=document.getElementById("thovid-ad-video")?.value||"";
const hours=Number(document.getElementById("thovid-ad-hours")?.value||0);
if(!videoId||!thovidAdVideoCache[videoId]){status.textContent="Choose one of your uploaded videos.";return;}
if(!THOVID_AD_PRICES[hours]){status.textContent="Choose a valid promotion duration.";return;}
if(!document.getElementById("thovid-ad-payment-confirm")?.checked){status.textContent="Please confirm the payment instructions first.";return;}
const button=document.getElementById("thovid-ad-submit");button.disabled=true;status.textContent="Submitting request...";
try{
const result=await thovidAdApi("/thovid-ads/request",{videoId,hours,inPlayer:$("tv-placement").checked,delay:$("tv-delay").checked?15:0});
status.textContent=result.message||"Request submitted. Your ad will start after payment is received and verified.";
document.getElementById("thovid-ad-payment-confirm").checked=false;
await loadThoVidAdRequests();
}catch(error){status.textContent=error.message||"Could not submit your request.";}
finally{button.disabled=false;}
}
async function loadThoVidAdRequests(){
const host=document.getElementById("thovid-ad-my-requests");if(!host)return;
try{
const data=await thovidAdApi("/thovid-ads/my-requests");
host.replaceChildren();
const heading=document.createElement("h3");heading.textContent="Your hosted ads and requests";host.append(heading);
if(!data.requests?.length){host.append(document.createTextNode("No ad requests yet."));return;}
data.requests.forEach(item=>{
const row=tvNode("p"),link=tvNode("a",item.videoTitle||"Video");link.href="/video="+encodeURIComponent(item.videoId);
row.append(link," · "+item.hours+"h · $"+Number(item.priceCad||0).toFixed(2)+" CAD · "+(item.inPlayer?"Home + player, skip after "+item.delay+"s":"Homepage")+" · "+(item.status==="ACTIVE"&&item.expiresAt<Date.now()?"EXPIRED":item.status)+" · "+new Date(item.createdAt).toLocaleDateString());host.append(row);
});
}catch(error){host.textContent="Your requests could not be loaded: "+error.message;}
}
async function loadThoVidAdAdmin(){
const host=document.getElementById("thovid-ad-admin-results"),pending=document.getElementById("thovid-ad-pending"),activeHost=document.getElementById("thovid-ad-active-list");
if(!host||!pending)return;
try{
const data=await thovidAdApi("/thovid-ads/admin-list");
if(activeHost){
activeHost.replaceChildren();
const activeAds=Array.isArray(data.activeAds)?data.activeAds:[];
if(!activeAds.length)activeHost.textContent="There are no active homepage ads.";
activeAds.forEach(ad=>{
const row=document.createElement("div");row.style.cssText="border:1px solid #ccc;padding:9px;margin:7px 0;display:flex;gap:8px;align-items:center;justify-content:space-between;flex-wrap:wrap";
const label=document.createElement("span");label.textContent=(ad.title||ad.videoId)+" — "+ad.hours+" hours — expires "+(ad.expiresAt?new Date(Number(ad.expiresAt)).toLocaleString():"unknown");
const remove=document.createElement("button");remove.type="button";remove.textContent="Remove ad";remove.style.cssText="background:#fff0f0;border:1px solid #c66;color:#900";
remove.onclick=async()=>{if(!confirm("Remove this promotion from ThoVid now?"))return;remove.disabled=true;try{await thovidAdApi("/thovid-ads/admin-remove",{adId:ad.id});await loadThoVidAdAdmin();}catch(e){alert(e.message);remove.disabled=false;}};
row.append(label,remove);activeHost.append(row);
});
}
pending.replaceChildren();
if(!data.requests?.length)pending.textContent="No pending requests.";
data.requests?.forEach(item=>{
const row=document.createElement("div");row.style.cssText="border:1px solid #ccc;padding:9px;margin:7px 0";
const label=document.createElement("span");label.textContent=(item.videoTitle||item.videoId)+" — "+item.email+" — "+item.hours+"h — "+item.status+" ";
label.textContent+=" · $"+Number(item.priceCad||0).toFixed(2)+" CAD · "+(item.inPlayer?"Player + home / skip "+item.delay+"s":"Homepage");
const activate=document.createElement("button");activate.textContent="Verify payment & activate";activate.disabled=item.status==="ACTIVE"||item.status==="REMOVED";
activate.onclick=async()=>{if(!confirm("Confirm you received the mailed payment and activate this homepage ad?"))return;activate.disabled=true;try{await thovidAdApi("/thovid-ads/admin-activate",{requestId:item.id,playerRequest:item.inPlayer===true});await loadThoVidAdAdmin();}catch(e){alert(e.message);activate.disabled=false;}};
row.append(label,activate);pending.append(row);
});
}catch(error){if(activeHost)activeHost.textContent="Active ads could not be loaded: "+error.message;pending.textContent="Admin requests could not be loaded: "+error.message;}
}
async function searchThoVidAdVideos(){
const host=document.getElementById("thovid-ad-admin-results"),query=(document.getElementById("thovid-ad-admin-search")?.value||"").trim().toLowerCase();
if(!host)return;host.replaceChildren();
if(query.length<2){host.textContent="Enter at least two characters to search.";return;}
try{
const snap=await get(ref(db,"videos"));const rows=Object.entries(snap.val()||{}).filter(([id,v])=>v&&!v.terminated&&((String(v.title||"")+" "+String(v.channelName||"")+" "+id).toLowerCase().includes(query))).slice(0,10);
if(!rows.length){host.textContent="No matching videos.";return;}
rows.forEach(([id,v])=>{
const row=document.createElement("div");row.style.cssText="border:1px solid #ccc;padding:9px;margin:7px 0";
const label=document.createElement("span");label.textContent=(v.title||"Untitled")+" — "+(v.channelName||"Creator")+" ";
const duration=document.createElement("select");[5,10,15,20].forEach(h=>duration.add(new Option(h+" hours — $"+THOVID_AD_PRICES[h].toFixed(2),String(h))));
const activate=document.createElement("button");activate.textContent="Verify payment & add to homepage";
activate.onclick=async()=>{if(!confirm("Only activate this if the creator's mailed payment has been received. Add this video as a homepage ad?"))return;activate.disabled=true;try{await thovidAdApi("/thovid-ads/admin-add",{videoId:id,hours:Number(duration.value)});alert("Homepage ad activated.");await loadThoVidAdAdmin();}catch(e){alert(e.message);activate.disabled=false;}};
row.append(label,duration,activate);host.append(row);
});
}catch(error){host.textContent="Video search failed: "+error.message;}
}
document.getElementById("thovid-ad-submit")?.addEventListener("click",submitThoVidAdRequest);
document.getElementById("thovid-ad-admin-search")?.addEventListener("input",()=>{clearTimeout(window.thovidAdSearchTimer);window.thovidAdSearchTimer=setTimeout(searchThoVidAdVideos,250);});
// Local clip editor. Only a downloaded copy can enter the normal upload flow.
function setupClipEditor(){
const el=name=>$("clip-"+name);
const player=el("player"),file=el("file"),start=el("start"),end=el("end"),download=el("download");
const capture=HTMLCanvasElement.prototype.captureStream;
const format=window.MediaRecorder?.isTypeSupported&&capture&&["video/webm;codecs=vp8,opus","video/webm","video/mp4"].find(type=>MediaRecorder.isTypeSupported(type));
el("save").textContent=format?.startsWith("video/mp4")?"Export MP4":"Export WebM";
let source="",result="",job=null,musicUrl="",audioContext,originalGain,musicGain,mixDestination;
const music=new Audio();music.loop=true;
const filter=()=> "brightness("+el("bright").value+") contrast("+el("contrast").value+") saturate("+el("color").value+")";
function applyEffects(){player.style.filter=filter();player.playbackRate=Number(el("speed").value);if(originalGain)originalGain.gain.value=el("silent").checked?0:Number(el("volume").value);if(musicGain)musicGain.gain.value=Number(el("mix").value);}
async function prepareAudio(){
if(!audioContext){audioContext=new (window.AudioContext||window.webkitAudioContext)();mixDestination=audioContext.createMediaStreamDestination();originalGain=audioContext.createGain();musicGain=audioContext.createGain();audioContext.createMediaElementSource(player).connect(originalGain);audioContext.createMediaElementSource(music).connect(musicGain);for(const gain of [originalGain,musicGain]){gain.connect(mixDestination);gain.connect(audioContext.destination);}}
await audioContext.resume();applyEffects();
}
el("music").onchange=()=>{music.pause();if(musicUrl)URL.revokeObjectURL(musicUrl);musicUrl="";music.removeAttribute("src");const selected=el("music").files[0];if(selected)music.src=musicUrl=URL.createObjectURL(selected);validate();};
const report=text=>el("status").textContent=text;
function clearResult(){
if(result)URL.revokeObjectURL(result);
result="";
download.hidden=true;
download.removeAttribute("href");
}
function validate(){
clearResult();
const valid=Number.isFinite(player.duration)&&player.duration>0&&start.value!==""&&end.value!==""&&+start.value>=0&&+start.value<+end.value&&+end.value<=player.duration;
el("preview").disabled=!valid;
el("save").disabled=!valid||!format;
report(!valid?"Choose a start before the end, within the video.":(+end.value-start.value).toFixed(2)+" seconds · "+(format?"Export takes that long. Keep this tab open.":"Use desktop Chrome or Edge for WebM export."));
return valid;
}
function reset(){
start.value=0;
end.value=player.duration;
el("silent").checked=player.muted=false;for(const id of ["volume","speed","bright","contrast","color"])el(id).value=1;el("mix").value=.35;applyEffects();
player.currentTime=0;
validate();
}
function finish(task,message){
if(job!==task)return;
job=null;
clearInterval(task.timer);
cancelAnimationFrame(task.frame);music.pause();
player.pause();
player.controls=true;
file.disabled=el("range").disabled=false;
el("stop").hidden=true;
if(task.recorder?.state==="recording")task.recorder.stop();
task.stream?.getTracks().forEach(track=>track.stop());
validate();
report(message);
}
function cancel(){
if(job)finish(job,"Cancelled.");
player.pause();
}
function close(clearInput=true){
cancel();
clearResult();
if(source)URL.revokeObjectURL(source);
source="";
player.removeAttribute("src");
player.load();
if(clearInput){file.value="";music.pause();music.removeAttribute("src");if(musicUrl)URL.revokeObjectURL(musicUrl);musicUrl="";el("music").value="";}
player.hidden=el("range").disabled=el("preview").disabled=el("save").disabled=true;
report("Choose a video to begin.");
}
file.onchange=()=>{
const input=file.files[0];
if(!input)return;
close(false);
file.nameForClip=input.name.replace(/\.[^.]+$/,"")+"-clip."+(format?.startsWith("video/mp4")?"mp4":"webm");
player.src=source=URL.createObjectURL(input);
report("Loading video…");
};
player.onloadedmetadata=()=>{
if(!source)return;
player.hidden=false;
if(!Number.isFinite(player.duration)||!player.videoWidth)return report("This video has no usable duration or picture. Choose another file.");
el("range").disabled=false;
reset();
};
player.onerror=()=>{
cancel();
report("Could not play this video. Choose a different file.");
};
el("in").onclick=()=>{start.value=player.currentTime.toFixed(2);validate()};
el("out").onclick=()=>{end.value=Math.min(player.duration,Number(player.currentTime.toFixed(2)));validate()};
el("range").oninput=()=>{applyEffects();validate()};
el("reset").onclick=reset;
el("stop").onclick=cancel;
async function run(exporting){
if(job||!validate())return;
player.pause();
const task=job={};
file.disabled=el("range").disabled=el("preview").disabled=el("save").disabled=true;
el("stop").hidden=false;
player.controls=false;
player.muted=false;
applyEffects();
report(exporting?"Exporting…":"Previewing…");
try{
await prepareAudio();if(job!==task)return;
player.currentTime=+start.value;
if(player.seeking)await new Promise((resolve,reject)=>{
const done=()=>{clearTimeout(timer);resolve()};
const timer=setTimeout(()=>{player.removeEventListener("seeked",done);reject(Error("Seeking timed out. Try a different start time."))},12000);
player.addEventListener("seeked",done,{once:true});
});
if(job!==task)return;
if(exporting){
const canvas=document.createElement("canvas");canvas.width=player.videoWidth;canvas.height=player.videoHeight;
const ctx=canvas.getContext("2d");
const draw=()=>{if(job!==task)return;ctx.filter=filter();ctx.drawImage(player,0,0,canvas.width,canvas.height);task.frame=requestAnimationFrame(draw);};draw();
const stream=task.stream=capture.call(canvas,30);
for(const track of mixDestination.stream.getAudioTracks())stream.addTrack(track.clone());
if(!stream.getVideoTracks().length)throw Error("No video track available.");
const recorder=task.recorder=new MediaRecorder(stream,{mimeType:format});
const chunks=[];
recorder.ondataavailable=e=>{if(e.data.size)chunks.push(e.data)};
recorder.onerror=()=>finish(task,"Export failed. Try another file.");
recorder.onstop=()=>{
if(job!==task)return;
if(!chunks.length||(!player.ended&&player.currentTime<+end.value-0.05))return finish(task,"Export stopped early. Try again.");
finish(task,"Clip ready. Download it before leaving Studio.");
download.href=result=URL.createObjectURL(new Blob(chunks,{type:format}));
download.download=file.nameForClip;
download.hidden=false;
};
recorder.start(1000);
}
if(musicUrl){music.currentTime=0;await music.play();}if(job!==task){music.pause();return;}
await player.play();
if(job!==task)return;
task.timer=setInterval(()=>{
if(player.currentTime<+end.value&&!player.ended)return;
clearInterval(task.timer);
player.pause();
if(!exporting)return finish(task,"Preview complete.");
if(task.recorder.state==="recording")task.recorder.stop();
},25);
}catch(error){finish(task,"Could not start clip. "+error.message)}
}
el("preview").onclick=()=>run(false);
el("save").onclick=()=>run(true);
new MutationObserver(()=>{
if($("dashboard-view").style.display==="none"&&source)close();
else if($("studio-editor").style.display==="none")cancel();
}).observe($("dashboard-view"),{attributes:true,attributeFilter:["style"],subtree:true});
}
setupClipEditor();

function filterStudioVideos(){
const term=$("studio-video-filter").value.trim().toLowerCase();
const field=$("studio-video-sort").value;
const list=$("studio-video-list");
const items=Array.from(list.querySelectorAll(".studio-video-item"));
let count=0;
items.sort((a,b)=>Number(b.dataset[field])-Number(a.dataset[field])||Number(b.dataset.uploaded)-Number(a.dataset.uploaded));
for(const item of items){
const visible=item.querySelector(".studio-video-title").textContent.toLowerCase().includes(term);
item.style.display=visible?"":"none";
if(visible)count++;
}
if(items.length)list.replaceChildren(...items);
$("studio-video-count-visible").textContent=count+" of "+items.length;
}
$("studio-video-filter").oninput=filterStudioVideos;
$("studio-video-sort").onchange=filterStudioVideos;
function openStudioPage(page){
if(!["overview","analytics","videos","editor","playlists","drafts","scheduled","profile","ads"].includes(page))page="overview";
$("dashboard-view").scrollTop=0;


document.querySelectorAll(".studio-page").forEach(x=>{
x.style.display="none"
});

document.querySelectorAll("[data-studio-tab]").forEach(x=>{
x.classList.remove("active")
});

const target=document.getElementById("studio-"+page);

if(target){
target.style.display="block"
}

document.querySelectorAll('[data-studio-tab="'+page+'"]').forEach(x=>{
x.classList.add("active")
});

const loader={analytics:loadStudioAnalytics,videos:loadStudioVideos,playlists:loadStudioPlaylists,drafts:loadStudioDrafts,scheduled:loadStudioScheduled,ads:loadThoVidAdsStudio}[page];
if(loader)Promise.resolve().then(()=>loader()).catch(error=>{console.error("Studio "+page,error);showMessage("Could not load "+page+": "+error.message);});

}

$("studio-create-playlist")?.addEventListener("click",()=>openPlaylistEditor().catch(error=>showMessage("Could not create playlist: "+error.message)));

async function loadStudio(){

if(!currentUser||!currentChannelId)return;

try{

const channelSnap=await get(
ref(db,"channels/"+currentChannelId)
);

if(!channelSnap.exists())return;

const channel=channelSnap.val()||{};
$("studio-profile-name").value=channel.name||"";
$("studio-profile-username").value=channel.username||"";
$("studio-profile-description").value=channel.description||"";
const studioProfilePreview=$("studio-profile-picture-preview");
if(studioProfilePreview){studioProfilePreview.src=channelArtworkImageUrl(channel,"profile");studioProfilePreview.onerror=()=>{studioProfilePreview.src=NO_PROFILE;};}
const studioBannerPreview=$("studio-profile-banner-preview-image");
if(studioBannerPreview&&channelArtworkImageUrl(channel,"banner")){studioBannerPreview.src=channelArtworkImageUrl(channel,"banner");$("studio-profile-banner-preview").style.display="block";}
else if($("studio-profile-banner-preview"))$("studio-profile-banner-preview").style.display="none";
if($("studio-profile-picture-file"))$("studio-profile-picture-file").value="";
if($("studio-profile-banner-file"))$("studio-profile-banner-file").value="";

const likes=Number(channel.likes||0);

const dashboardLikes = $("dashboard-likes");
const studioLikes = $("studio-analytics-likes");

if (dashboardLikes) {
dashboardLikes.textContent = likes.toLocaleString();
}

if (studioLikes) {
studioLikes.textContent = likes.toLocaleString();
}

const videosSnap=await get(ref(db,"videos"));

const videos=videosSnap.val()||{};
tvTrailerChoices(channel,videos);
const mine=[];

Object.entries(videos).forEach(([id,v])=>{

if(!v)return;

if(
v.scheduledAt&&
Number(v.scheduledAt)>Date.now()
)return;

if(v.ownerId===currentUser.uid&&String(v.channelId||"")===String(currentChannelId)){

mine.push({
id,
...v
});

}

});

const totalViews=mine.reduce(
(total,v)=>total+Number(v.views||0),
0
);
const totalWatchSeconds=mine.reduce((total,v)=>total+Number(v.watchSeconds||0),0);
const totalWatchEl=$("studio-total-watch-time");
if(totalWatchEl)totalWatchEl.textContent=formatWatchTime(totalWatchSeconds);

const totalViewsEl=$("studio-total-views");
const videoCountEl=$("studio-video-count");
const analyticsViewsEl=$("studio-analytics-views");
const analyticsVideosEl=$("studio-analytics-videos");

if(totalViewsEl){
totalViewsEl.textContent=totalViews.toLocaleString();
}

if(videoCountEl){
videoCountEl.textContent=mine.length.toLocaleString();
}

if(analyticsViewsEl){
analyticsViewsEl.textContent=totalViews.toLocaleString();
}

if(analyticsVideosEl){
analyticsVideosEl.textContent=mine.length.toLocaleString();
}

thovidLoadStudioOverviewVideos(videos);

}catch(e){

console.error("ThoVid Studio:",e);

showMessage(
"Could not load ThoVid Studio: "+e.message
);

}

}

async function loadStudioAnalytics(){
$("studio-advanced-analytics").style.display="none";
if(!currentUser||!currentChannelId)return;
try{
const [channelSnap,videosSnap,commentsSnap,postsSnap]=await Promise.all([
get(ref(db,"channels/"+currentChannelId)),
get(ref(db,"videos")),
get(ref(db,"videoComments")),
get(ref(db,"communityPosts/"+currentChannelId))
]);
const channel=channelSnap.val()||{}, videos=videosSnap.val()||{}, comments=commentsSnap.val()||{}, posts=postsSnap.val()||{};
const mine=Object.entries(videos).filter(([id,v])=>v&&v.ownerId===currentUser.uid&&String(v.channelId||"")===String(currentChannelId)&&!(v.scheduledAt&&Number(v.scheduledAt)>Date.now()));
const views=mine.reduce((n,[id,v])=>n+Number(v.views||0),0);
const totalWatchSeconds=mine.reduce((n,[id,v])=>n+Number(v.watchSeconds||0),0);
const videoLikes=mine.reduce((n,[id,v])=>n+Number(v.likes||0),0);
let commentCount=0;
for(const [videoId,byId] of Object.entries(comments)){
const video=videos[videoId];
if(!video||video.channelId!==currentChannelId||video.ownerId!==currentUser.uid||!byId||typeof byId!=="object")continue;
commentCount+=Object.keys(byId).length;
for(const value of Object.values(byId)){if(value&&value.replies&&typeof value.replies==="object")commentCount+=Object.keys(value.replies).length;}
}
const count=mine.length, channelLikes=Number(channel.likes||0);
tvInsights(currentChannelId,mine,views).catch(()=>{$("tv-insights").append(tvNode("p","Audience data is currently unavailable."))})
$("studio-analytics-likes").textContent=channelLikes.toLocaleString();
$("studio-analytics-views").textContent=views.toLocaleString();
$("studio-analytics-videos").textContent=count.toLocaleString();
const setMetric=(id,value)=>{const el=$(id);if(el)el.textContent=String(value)};
setMetric("studio-analytics-watch-time",formatWatchTime(totalWatchSeconds));
const overviewWatch=$("studio-total-watch-time");
if(overviewWatch)overviewWatch.textContent=formatWatchTime(totalWatchSeconds);
const watchList=$("studio-watch-stat-list");
if(watchList){
const sorted=[...mine].sort((a,b)=>Number(b[1].watchSeconds||0)-Number(a[1].watchSeconds||0));
watchList.innerHTML="";
if(!sorted.length)watchList.innerHTML='<p class="empty">No video watch statistics yet.</p>';
sorted.forEach(([id,video])=>{
const row=document.createElement("div");
row.className="studio-watch-stat-item";
const title=document.createElement("span");
title.textContent=video.title||"Untitled video";
const value=document.createElement("strong");
value.textContent=formatWatchTime(video.watchSeconds||0);
row.append(title,value);
watchList.appendChild(row);
});
}
setMetric("studio-avg-views",count?Math.round(views/count).toLocaleString():"0");
setMetric("studio-video-likes",videoLikes.toLocaleString());
setMetric("studio-comment-count",commentCount.toLocaleString());
setMetric("studio-community-count",Object.keys(posts).length.toLocaleString());
renderPremiumMetrics(channel,videos,mine,views,videoLikes,totalWatchSeconds,commentCount);
setMetric("studio-like-rate",views?((videoLikes/views)*100).toFixed(1)+"%":"0%");
}catch(e){console.error("Studio analytics:",e);showMessage("Some analytics could not load: "+e.message)}
}

async function loadStudioVideos(){

const list=$("studio-video-list");

if(!list)return;

list.innerHTML="Loading...";
$("studio-video-count-visible").textContent="";

try{

const snap=await get(ref(db,"videos"));

const videos=snap.val()||{};

const mine=[];

Object.entries(videos).forEach(([id,v])=>{

if(!v)return;

if(v.ownerId===currentUser.uid&&String(v.channelId||"")===String(currentChannelId)){

mine.push({
...v,
id
});

}

});

mine.sort((a,b)=>
Number(b.uploaded||0)-Number(a.uploaded||0)
);

if(!mine.length){

list.innerHTML=
'<p class="empty">You have no videos yet.</p>';

return;

}

list.innerHTML="";

mine.forEach(video=>{

const item=document.createElement("div");

item.className="studio-video-item";

for(const key of ["uploaded","likes","views"])item.dataset[key]=Number(video[key])||0;
const img=document.createElement("img");

img.loading="lazy";
loadThumbnailWithServerFallback(img,video);

const info=document.createElement("div");

info.className="studio-video-info";

const title=document.createElement("div");

title.className="studio-video-title";

title.textContent=video.title||"Untitled";

const meta=document.createElement("div");

meta.className="studio-video-meta";

meta.textContent =
(video.madeForKids?"Made for kids • ":"")+
"Views: " +
Number(video.views || 0).toLocaleString() +
" • Likes: " +
Number(video.likes || 0).toLocaleString() +
" • Uploaded: " +
(formatUploadedDate(video.uploaded) || "Date unavailable");

const buttons=document.createElement("div");

const edit=document.createElement("button");

edit.textContent="Edit";

edit.onclick=()=>{
openEditModal(video,video.id,title,img)
};

const open=document.createElement("button");

open.textContent="View";

open.onclick=()=>{
openVideo(video,video.id)
};

buttons.append(edit,open);
tvEndEditor(video,mine,buttons);

info.append(title,meta,buttons);

item.append(img,info);

list.appendChild(item);

});
filterStudioVideos();

}catch(e){

list.innerHTML=
'<p class="empty">Could not load videos.</p>';

}

}

async function loadStudioDrafts(){

const list=$("studio-draft-list");

if(!list||!currentUser)return;

list.innerHTML="Loading...";

try{

const snap=await get(
ref(db,"drafts/"+currentUser.uid)
);

const drafts=snap.val()||{};

list.innerHTML="";

const entries=Object.entries(drafts);

if(!entries.length){

list.innerHTML=
'<p class="empty">No drafts yet.</p>';

return;

}

entries.sort((a,b)=>
Number(b[1].updatedAt||0)-
Number(a[1].updatedAt||0)
);

entries.forEach(([id,draft])=>{

const item=document.createElement("div");

item.className="studio-draft";

const title=document.createElement("strong");

title.textContent=draft.title||"Untitled draft";

const info=document.createElement("div");

info.style.fontSize="13px";
info.style.color="#666";
info.style.marginTop="5px";

info.textContent=
"Last saved "+
formatDate(draft.updatedAt);

const load=document.createElement("button");

load.textContent="Load";

load.onclick=()=>{

$("studio-draft-title").value=
draft.title||"";

$("studio-draft-description").value=
draft.description||"";

$("studio-draft-thumbnail").value=
draft.thumbnail||"";

showMessage("Draft loaded.");

};

const remove=document.createElement("button");

remove.textContent="Delete";

remove.onclick=async()=>{

await set(
ref(db,"drafts/"+currentUser.uid+"/"+id),
null
);

loadStudioDrafts();

};

item.append(title,info,load,remove);

list.appendChild(item);

});

}catch(e){

list.innerHTML=
'<p class="empty">Could not load drafts.</p>';

}

}

$("studio-save-draft").onclick=async()=>{

if(!currentUser){

return showMessage(
"You must be logged in."
);

}

const title=$("studio-draft-title").value.trim();

const description=
$("studio-draft-description").value.trim();

const thumbnail=
$("studio-draft-thumbnail").value.trim();

if(!title){

return showMessage(
"Enter a draft title."
);

}

try{

const draftRef=push(
ref(db,"drafts/"+currentUser.uid)
);

await set(draftRef,{

title,
description,
thumbnail,
updatedAt:Date.now()

});

$("studio-draft-title").value="";
$("studio-draft-description").value="";
$("studio-draft-thumbnail").value="";

await loadStudioDrafts();

showMessage("Draft saved.");

}catch(e){

showMessage(
"Could not save draft: "+e.message
);

}

};

async function loadStudioScheduled(){

const list=$("studio-scheduled-list");

if(!list||!currentUser)return;

list.innerHTML="Loading...";

try{

const snap=await get(ref(db,"videos"));

const videos=snap.val()||{};

const scheduled=[];

Object.entries(videos).forEach(([id,v])=>{

if(!v)return;

if(
v.ownerId===currentUser.uid&&v.channelId===currentChannelId&&
v.scheduledAt&&
Number(v.scheduledAt)>Date.now()
){

scheduled.push({
id,
...v
});

}

});

scheduled.sort((a,b)=>
Number(a.scheduledAt)-
Number(b.scheduledAt)
);

list.innerHTML="";

if(!scheduled.length){

list.innerHTML=
'<p class="empty">No scheduled videos.</p>';

return;

}

scheduled.forEach(video=>{

const item=document.createElement("div");

item.className="studio-video-item";

const img=document.createElement("img");

img.loading="lazy";
loadThumbnailWithServerFallback(img,video);

const info=document.createElement("div");

info.className="studio-video-info";

const title=document.createElement("div");

title.className="studio-video-title";

title.textContent=
video.title||"Untitled";

const date=document.createElement("div");

date.className="studio-video-meta";

date.textContent=
"Scheduled for "+
new Date(
Number(video.scheduledAt)
).toLocaleString();

const cancel=document.createElement("button");

cancel.textContent="Publish Now";

cancel.onclick=async()=>{

await update(
ref(db,"videos/"+video.id),
{
scheduledAt:null,
publishedAt:Date.now()
}
);

showMessage("Video published.");

loadStudioScheduled();

};

info.append(title,date,cancel);

item.append(img,info);

list.appendChild(item);

});

}catch(e){

list.innerHTML=
'<p class="empty">Could not load scheduled videos.</p>';

}

}

document.querySelectorAll("[data-studio-tab]").forEach(button=>{

button.onclick=()=>{

openStudioPage(
button.dataset.studioTab
);

};

});


/* ThoVid Beta additions: community posts, Trendly and channel tabs. */
let trendlySortMode="trending";
function showMainView(viewId){
if(viewId==="trendly-view"&&!currentUser){showMessage("Please sign in to open Trendly.");return;}
["trendly-view","games-view","game-player-view","dashboard-view","settings-view","playlist-view","channel-view","video-view","mod-view","ban-view","live-stream-view"].forEach(id=>{const el=$(id);if(el)el.style.display="none"});
$("auth").style.display=currentUser?"none":"block";
$("search-area").style.display=currentUser?"block":"none";
$("app").style.display=currentUser?"block":"none";
$("user-area").style.display=currentUser?"flex":"none";
$(viewId).style.display="block";
}
async function fetchPublicVideos(){
const [vs,cs]=await Promise.all([get(ref(db,"videos")),tvChannels()]);
const videos=vs.val()||{},channels=cs.val()||{};
return Object.entries(videos).filter(([id,v])=>{
if(!v) return false;
const c=channels[v.channelId];
return !v.terminated && !(v.banned&&banIsActive(v.ban)) && !(v.scheduledAt&&Number(v.scheduledAt)>Date.now()) && !channelIsUnavailable(c);
}).map(([id,v])=>({id,v,channel:channels[v.channelId]||{}}));
}
async function openTrendly(mode=trendlySortMode){
trendlySortMode=mode;showMainView("trendly-view");
const list=$("trendly-list");list.innerHTML='<p class="empty">Loading Trendly...</p>';
try{
const rows=await fetchPublicVideos();
const now=Date.now();
rows.sort((a,b)=>{
if(mode==="views")return Number(b.v.views||0)-Number(a.v.views||0);
if(mode==="newest")return Number(b.v.publishedAt||Date.parse(b.v.uploaded)||0)-Number(a.v.publishedAt||Date.parse(a.v.uploaded)||0);
const ageA=Math.max(1,(now-Number(a.v.publishedAt||Date.parse(a.v.uploaded)||now))/3600000);
const ageB=Math.max(1,(now-Number(b.v.publishedAt||Date.parse(b.v.uploaded)||now))/3600000);
return ((Number(b.v.views||0)+Number(b.v.likes||0)*3)/Math.pow(ageB+2,.65))-((Number(a.v.views||0)+Number(a.v.likes||0)*3)/Math.pow(ageA+2,.65));
});
list.innerHTML="";
if(!rows.length){list.innerHTML='<p class="empty">No public videos are available yet.</p>';return;}
rows.slice(0,100).forEach(({id,v})=>list.appendChild(createVideoElement(v,id)));
}catch(e){console.error(e);list.textContent="Could not load Trendly: "+e.message;}
}
async function loadCommunityPosts(channelId){
const list=$("community-post-list"),composer=$("community-post-composer");
if(!list)return;
if(communityPostsUnsubscribe){communityPostsUnsubscribe();communityPostsUnsubscribe=null}
for(const unsubscribe of communityDiscussionUnsubs.values()){try{unsubscribe();}catch{}}
communityDiscussionUnsubs.clear();
list.innerHTML='<p class="empty">Loading community posts...</p>';
try{
const channelSnap=await get(ref(db,"channels/"+channelId));
const channel=channelSnap.val()||{};
const isOwner=!!currentUser&&currentUser.uid===channel.ownerId;
composer.style.display=isOwner?"block":"none";
const postsRef=ref(db,"communityPosts/"+channelId);
communityPostsUnsubscribe=onValue(postsRef,snap=>{
for(const unsubscribe of communityDiscussionUnsubs.values()){try{unsubscribe();}catch{}}
communityDiscussionUnsubs.clear();
const posts=snap.val()||{};
const entries=Object.entries(posts).filter(([id,p])=>p&&typeof p==="object").sort((a,b)=>Number(b[1].createdAt||0)-Number(a[1].createdAt||0));
list.innerHTML="";
if(!entries.length){list.innerHTML='<p class="empty">No community posts yet.</p>';return}
entries.forEach(([id,p])=>{
const card=document.createElement("article");card.className="community-post";
const head=document.createElement("div");head.className="community-post-head";
const author=document.createElement("strong");author.textContent=channel.name||"Channel";
const date=document.createElement("small");date.textContent=p.createdAt?new Date(Number(p.createdAt)).toLocaleString():"";
head.append(author,date);
const body=document.createElement("p");body.className="community-post-body";body.textContent=String(p.text||"");
card.append(head,body);
tvRich(body,p.text);tvPoll(card,channelId,id,p);
card.append(tvButton("Report post",()=>openReport("post",{channelId,postId:id})));
if(isOwner){
const del=document.createElement("button");del.textContent="Delete post";del.onclick=async()=>{try{await remove(ref(db,"communityPosts/"+channelId+"/"+id));showMessage("Post deleted.")}catch(e){showMessage("Could not delete post. Check Firebase Database Rules: "+e.message)}};card.append(del);
}
list.appendChild(card);
});
},error=>{console.error("Community posts listener:",error);list.textContent="Could not load posts. Check Firebase Realtime Database Rules: "+error.message});
}catch(e){console.error(e);list.textContent="Could not load community posts: "+e.message}
}
$("community-post-submit")?.addEventListener("click",async()=>{
if(!currentUser||!currentChannelId)return showMessage("Sign in and open your channel to publish.");
const textValue=$("community-post-text").value.trim();
if(!textValue)return showMessage("Write something before publishing.");
if(textValue.length>2000)return showMessage("Posts must be 2,000 characters or fewer.");
try{
const channelSnap=await get(ref(db,"channels/"+currentChannelId));
if(!channelSnap.exists()||channelSnap.val()?.ownerId!==currentUser.uid)return showMessage("Only the channel owner can publish posts.");
const postRef=push(ref(db,"communityPosts/"+currentChannelId));
const choices=$("tv-choices").value.split("|").map(x=>x.trim()).filter(Boolean);
if(choices.length&&(choices.length<2||choices.length>6||new Set(choices).size!==choices.length||choices.some(x=>x.length>70)))return showMessage("Enter 2–6 different choices of up to 70 characters.");
await tvPostLimit("post");await set(postRef,{...(choices.length?{choices}:{}),text:textValue,ownerId:currentUser.uid,channelId:currentChannelId,createdAt:Date.now()});
$("tv-choices").value="";tvMentions(textValue,{channelId:currentChannelId,postId:postRef.key}).catch(console.warn);
$("community-post-text").value="";showMessage("Community post published.");
}catch(e){console.error(e);showMessage("Could not publish post. Firebase Database Rules may need to allow channel owners to write communityPosts: "+e.message)}
});
tvInstallFeatures();
installSeries();
document.querySelectorAll("[data-channel-tab]").forEach(button=>button.addEventListener("click",()=>{
const tab=button.dataset.channelTab;
const showCatalog=(tab==="series"||tab==="home")&&!$("channel-series-panel").hidden;
$("channel-series-panel").style.display=showCatalog?"block":"none";

const search=$("tv-channel-tools")?.querySelector('input[type="search"]');
if(search){search.value="";search.oninput()}
$("channel-shorts-panel").style.display=tab==="shorts"||(tab==="home"&&tvShortContext.length)?"block":"none";
if(tab==="shorts"||tab==="home")tvRememberShorts(tvShortContext);
document.querySelectorAll("[data-channel-tab]").forEach(b=>b.classList.toggle("active",b===button));
if(showCatalog)void renderSeries();
$("channel-videos-panel").style.display=tab==="videos"||(tab==="home"&&(!tvShortContext.length||$("channel-videos").querySelector(".video")))?"block":"none";
$("channel-community-panel").style.display=tab==="community"?"block":"none";
$("channel-playlists-panel").style.display=tab==="playlists"?"block":"none";
$("channel-games-panel").style.display=tab==="games"?"block":"none";
if(tab==="games"&&currentViewedChannelId){
const id=currentViewedChannelId;
get(ref(db,"channels/"+id)).then(s=>{if(id===currentViewedChannelId)return thovidLoadChannelGames(id,s.val()||{});}).catch(e=>console.warn(e));
}
if(tab==="community"&&currentViewedChannelId)loadCommunityPosts(currentViewedChannelId);
if(tab==="playlists"&&currentViewedChannelId)loadPublicChannelPlaylists(currentViewedChannelId);
}));
let currentViewedChannelId=null;
const originalOpenChannel= openChannel;
openChannel=async function(channelId){
currentViewedChannelId=channelId;
seriesContext=null;seriesLoadFailed=false;
seriesVisibility(false);
$("channel-series-panel").textContent="Loading series…";
$("channel-shorts-panel").style.display=$("channel-games-panel").style.display="none";
$("channel-shorts-panel").replaceChildren();tvShortContext=[];
document.querySelectorAll("[data-channel-tab]").forEach(b=>b.classList.toggle("active",b.dataset.channelTab==="home"));
$("channel-videos-panel").style.display="block";$("channel-community-panel").style.display="none";$("channel-playlists-panel").style.display="none";
return originalOpenChannel(channelId);
};
$("trendly-open")?.addEventListener("click",()=>openTrendly("trending"));
$("trendly-back")?.addEventListener("click",()=>showMainView("app"));
document.querySelectorAll("[data-trendly-sort]").forEach(button=>button.addEventListener("click",()=>openTrendly(button.dataset.trendlySort)));


// ThoVid livestream failover: try every configured Render server in order.
// Server 1 is primary; Servers 2 through 9 are backups.
// Signaling stays on the creator host; the replay can use any shared-storage backup.
const THOVID_LIVE_SERVERS=[...new Set(UPLOAD_SERVERS.map(url=>String(url).replace(/\/+$/,"")))];
let thovidLiveServer=THOVID_LIVE_SERVERS[0];
const THOVID_ICE_SERVERS=[{urls:"stun:stun.l.google.com:19302"},{urls:"stun:stun.cloudflare.com:3478"},{urls:"stun:global.stun.twilio.com:3478"}];
let thovidIceServers=THOVID_ICE_SERVERS;
async function thovidLoadIceServers(server){
const candidates=[server].filter(Boolean);
for(const host of candidates){
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
try{
const response=await fetch(host+"/live/config",{cache:"no-store",signal:controller.signal});
if(!response.ok)throw new Error("HTTP "+response.status);
const config=await response.json();
if(Array.isArray(config.iceServers)&&config.iceServers.length){thovidIceServers=config.iceServers;return true;}
throw new Error("No ICE server configuration returned");
}catch(error){console.warn("ThoVid live config unavailable on "+host+"; trying next backup:",error.message);}
finally{clearTimeout(timer);}
}
console.warn("ThoVid: no live server returned ICE configuration; using public STUN servers.");
return false;
}

let thovidBroadcastActive=false,thovidEnding=false,thovidReplayEnabled=true;
let thovidLiveStream=null,thovidRecorder=null,thovidRecordedChunks=[],thovidLiveStartedAt=0;
let thovidChunkUploadQueue=Promise.resolve(),thovidChunkIndex=0,thovidChunkUploaded=0,thovidChunkUploadError=null,thovidRecordingServer="",thovidPendingLiveChunks=new Map();
let thovidLiveId=null,thovidLiveSocket=null,thovidLiveBusy=false,thovidLiveMode="";
let thovidReplayJob=null,thovidReplayDisk=Promise.resolve(),thovidReplayDbPromise=null,thovidReplayDiskFailed=false,thovidReplayRetryTimer=0;
const thovidReplayTried=new Set(),thovidReplayCooldown=new Map();
let thovidReplayWatchId="";
let thovidCameraSource=null,thovidScreenSource=null,thovidMicSource=null,thovidCanvas=null,thovidCanvasContext=null;
let thovidAudioContext=null,thovidAudioDestination=null,thovidDesktopGainNode=null,thovidMicGainNode=null,thovidDesktopSourceNode=null,thovidMicSourceNode=null;
let thovidCameraFacing="user",thovidLiveMadeForKids=false,thovidLiveCategory="Entertainment";
let thovidDrawFrame=0,thovidDrawTimer=0,thovidVisibilityHandler=null,thovidPublisherPeers=new Map(),thovidViewerPeer=null,thovidIsViewer=false;
let thovidChatUnsub=null,thovidDirectoryUnsub=null,thovidThumbnail="",thovidLiveTitle="",thovidLiveDescription="",thovidVideoElement=null;
let thovidCurrentViewerId=null,thovidPendingIce=[];
let thovidKeepAliveTimer=0,thovidReconnecting=false,thovidViewerRetries=0,thovidViewerRetryTimer=0;
// Total outgoing WebRTC video the creator's connection is asked to carry, shared by
// every viewer (the creator uploads one copy per viewer). One viewer still gets up
// to 2.5 Mbps; with many viewers each gets a smaller share so the uplink is not
// saturated (which is what makes a stream stutter and drop).
const THOVID_LIVE_PEER_BUDGET=5000000;
const thovid$=id=>document.getElementById(id);
const thovidWsUrl=(server=thovidLiveServer)=>server.replace(/^http/,"ws")+"/live-signal";
function thovidStatus(text,live=false){thovid$("live-recording-status").textContent=text;thovid$("live-status").style.display=live?"inline-block":"none";}
function thovidSend(x){if(thovidLiveSocket?.readyState===WebSocket.OPEN)thovidLiveSocket.send(JSON.stringify(x));}

// Store only unconfirmed replay chunks in IndexedDB. The server is authoritative
// for confirmed chunks; a local write failure never discards the in-memory blob.
function thovidReplayDb(){
if(!thovidReplayDbPromise)thovidReplayDbPromise=new Promise((resolve,reject)=>{
if(!window.indexedDB)return reject(new Error("Browser recording storage unavailable."));
const req=indexedDB.open("thovid-live-replay-v1",1);
req.onupgradeneeded=()=>{if(!req.result.objectStoreNames.contains("replay"))req.result.createObjectStore("replay");};
req.onsuccess=()=>resolve(req.result);req.onerror=()=>reject(req.error||Error("Could not open replay storage."));req.onblocked=()=>reject(Error("Replay storage is blocked."));
}).catch(error=>{thovidReplayDbPromise=null;throw error;});
return thovidReplayDbPromise;
}
const thovidReplayKey=job=>job.uid+":"+job.streamId+":";
function thovidReplayWrite(work){
const task=thovidReplayDisk.then(async()=>{
const db=await thovidReplayDb();
await new Promise((resolve,reject)=>{const tx=db.transaction("replay","readwrite");tx.oncomplete=resolve;tx.onerror=()=>reject(tx.error);tx.onabort=()=>reject(tx.error||Error("Replay storage transaction aborted."));try{work(tx.objectStore("replay"));}catch(e){tx.abort();reject(e);}});
});
thovidReplayDisk=task.catch(error=>{thovidReplayDiskFailed=true;console.warn("ThoVid replay local recovery unavailable; keep this tab open:",error);});
return thovidReplayDisk;
}
function thovidReplayPersist(job,index,blob){
const key=thovidReplayKey(job),snapshot={...job};
return thovidReplayWrite(store=>{store.put(snapshot,key+"meta");if(blob)store.put(blob,key+"chunk:"+index);});
}
function thovidReplayForgetChunk(job,index){return thovidReplayWrite(store=>store.delete(thovidReplayKey(job)+"chunk:"+index));}
function thovidReplayForget(job){const key=thovidReplayKey(job);return thovidReplayWrite(store=>store.delete(IDBKeyRange.bound(key,key+"\uffff")));}
async function thovidReplayRead(uid){
await thovidReplayDisk;
const db=await thovidReplayDb();
return new Promise((resolve,reject)=>{const tx=db.transaction("replay","readonly"),req=tx.objectStore("replay").openCursor(IDBKeyRange.bound(uid+":",uid+":\uffff"));const rows=new Map();req.onsuccess=()=>{const cursor=req.result;if(!cursor)return resolve(rows);rows.set(cursor.key,cursor.value);cursor.continue();};req.onerror=()=>reject(req.error);tx.onabort=()=>reject(tx.error);});
}
const thovidReplayHosts=(preferred)=>[...new Set([preferred,...THOVID_LIVE_SERVERS].filter(host=>THOVID_LIVE_SERVERS.includes(host)))];
const thovidReplayServerName=host=>"Server "+(THOVID_LIVE_SERVERS.indexOf(host)+1);
const thovidReplayFinalStates=new Set(["finalizing","processing","waiting-for-chunks","complete","failed","queued","rendering","retry-wait","needs-attention"]);
async function thovidReplayQueueHosts(preferred){
const hosts=thovidReplayHosts(preferred);
const versions=await Promise.all(hosts.map(async host=>{
try{const r=await fetch(host+"/live/recording/capabilities",{cache:"no-store",signal:AbortSignal.timeout(12000)});const d=await r.json();return r.ok&&d.queueVersion>=2;}catch{return false;}
}));
return [...hosts.filter((_,i)=>versions[i]),...hosts.filter((_,i)=>!versions[i])];
}
function thovidReplayAccepted(job,server){
const key=thovidReplayKey(job);
return thovidReplayWrite(store=>{store.delete(IDBKeyRange.bound(key,key+"\uffff"));store.put({...job,server,acceptedAt:Date.now()},key+"watch");});
}
function thovidReplayStatusLabel(data){
const labels={queued:"Waiting in the server conversion queue",finalizing:"Waiting in the server conversion queue",rendering:"Converting MP4 in the background",processing:"Converting MP4 in the background","waiting-for-chunks":"Waiting for recording segments","retry-wait":"Conversion will retry automatically",failed:"Conversion failed; retry pending","needs-attention":"Conversion needs attention","awaiting-final-count":"Saved segments found; final recording count needs confirmation",complete:"Published"};
if(data.status==="rendering"&&data.stage==="assembling")return "Assembling recording segments"+(Number(data.segmentsAssembled)>0?" ("+data.segmentsAssembled+"/"+data.chunkExpected+")":"")+" in the background";
if(data.status==="rendering"&&data.stage==="saving-mp4")return "Saving the completed MP4";
if(data.status==="rendering"&&data.stage==="preparing")return "Preparing saved segments for MP4";
return labels[data.status]||"Preparing the recording";
}
async function thovidReplayToken(job){
if(!currentUser||currentUser.uid!==job.uid)throw Error("Sign in to the original livestream account to save this replay.");
return currentUser.getIdToken();
}
async function thovidUploadOneLiveChunk(streamId,index,blob,server,force=false){
const job=thovidReplayJob;
if(!job||job.streamId!==streamId)throw Error("Recording session no longer available.");
let lastError=null;
const hosts=thovidReplayHosts(thovidRecordingServer||server);
const ready=hosts.filter(host=>force||(thovidReplayCooldown.get(host)||0)<=Date.now());
if(!ready.length)throw Error("All recording servers are temporarily unavailable; segment "+index+" remains queued.");
for(const host of ready){
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),force?65000:30000);
try{
const token=await thovidReplayToken(job);
const retry=thovidReplayTried.has(index);
const form=new FormData();form.append("streamId",streamId);form.append("index",String(index));form.append("retry",retry?"1":"0");
// Preserve multipart compatibility with older backup servers. The Blob carries its MIME.
const uploadBlob=/^video\/(mp4|webm)(?:;|$)/i.test(blob.type||"")||!/^video\/(mp4|webm)(?:;|$)/i.test(job.mimeType||"")?blob:new Blob([blob],{type:job.mimeType});
form.append("chunk",uploadBlob,"segment-"+String(index).padStart(8,"0")+".bin");
thovidReplayTried.add(index);
const response=await fetch(host+"/live/recording/chunk",{method:"POST",headers:{Authorization:"Bearer "+token},body:form,signal:controller.signal,cache:"no-store"});
const data=await response.json().catch(()=>({}));
if(!response.ok||!data.success){const error=Error(data.error||"Segment "+index+" save failed (HTTP "+response.status+").");error.httpStatus=response.status;throw error;}
thovidReplayCooldown.delete(host);thovidRecordingServer=host;job.server=host;
thovidChunkUploaded++;
thovid$("live-upload-text").textContent="Saved "+thovidChunkUploaded+" recording segments using "+thovidReplayServerName(host)+".";
return data;
}catch(error){
lastError=error;
thovidReplayCooldown.set(host,Date.now()+(error.httpStatus===404||error.httpStatus===405?300000:30000));
console.warn("ThoVid replay segment "+index+" unavailable on "+thovidReplayServerName(host)+"; trying another backup:",error.message);
}finally{clearTimeout(timer);}
}
throw lastError||Error("Could not save recording segment "+index+".");
}
function thovidQueueRecordingChunk(blob){
const job=thovidReplayJob;
if(!blob?.size||!job)return;
const index=thovidChunkIndex++,streamId=job.streamId;
job.chunkCount=thovidChunkIndex;
thovidPendingLiveChunks.set(index,blob);
const persisted=thovidReplayPersist(job,index,blob);
thovidChunkUploadQueue=thovidChunkUploadQueue.then(async()=>{
try{await persisted;await thovidUploadOneLiveChunk(streamId,index,blob,job.server);thovidPendingLiveChunks.delete(index);thovidReplayTried.delete(index);await thovidReplayForgetChunk(job,index);}
catch(error){thovidChunkUploadError=error;console.warn("ThoVid live segment remains queued:",index,error);}
});
}
async function thovidFlushLiveChunks(streamId,server){
await thovidChunkUploadQueue;
for(const [index,blob] of [...thovidPendingLiveChunks.entries()].sort((a,b)=>a[0]-b[0])){
await thovidUploadOneLiveChunk(streamId,index,blob,server,true);
thovidPendingLiveChunks.delete(index);thovidReplayTried.delete(index);await thovidReplayForgetChunk(thovidReplayJob,index);
}
if(thovidPendingLiveChunks.size)throw thovidChunkUploadError||Error("Some recording segments could not be saved.");
}
async function thovidReplayStatus(job,host){
const token=await thovidReplayToken(job);
const response=await fetch(host+"/live/recording/status/"+encodeURIComponent(job.streamId),{headers:{Authorization:"Bearer "+token},cache:"no-store",signal:AbortSignal.timeout(15000)});
const data=await response.json().catch(()=>({}));
if(!response.ok||!data.success)return null;
return data;
}
async function thovidDeclareReplay(job){
if(job.declarationAccepted||job.declaring)return;
job.declaring=true;
try{
const token=await thovidReplayToken(job);
const hosts=await thovidReplayQueueHosts(job.server);
for(const host of hosts){
try{
const response=await fetch(host+"/live/recording/prepare/"+encodeURIComponent(job.streamId),{
method:"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},
body:JSON.stringify({chunkCount:job.chunkCount,thumbnail:job.thumbnail||"",sourceMode:job.sourceMode||"",mimeType:job.mimeType||""}),cache:"no-store",signal:AbortSignal.timeout(12000)});
const data=await response.json().catch(()=>({}));
if(response.ok&&data.success){job.declarationAccepted=true;console.info("ThoVid: exact recording segment count saved for automatic folder recovery.");return;}
}catch(error){console.warn("Recording declaration unavailable:",host,error.message);}
}
}finally{job.declaring=false;}
}
async function thovidFinalizeReplay(job){
let lastError=null;
for(const host of await thovidReplayQueueHosts(thovidRecordingServer||job.server)){
// Never re-submit an already accepted job after a lost HTTP response.
try{
const existing=await thovidReplayStatus(job,host);
if(existing&&thovidReplayFinalStates.has(existing.status)&&Number(existing.chunkExpected)===job.chunkCount)return host;
}catch(error){console.warn("Replay status check unavailable:",host,error.message);}
try{
const token=await thovidReplayToken(job);
const response=await fetch(host+"/live/recording/finalize/"+encodeURIComponent(job.streamId),{
method:"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},
body:JSON.stringify({chunkCount:job.chunkCount,thumbnail:job.thumbnail||"",sourceMode:job.sourceMode,mimeType:job.mimeType||""}),
cache:"no-store",signal:AbortSignal.timeout(35000)});
const data=await response.json().catch(()=>({}));
if(response.ok&&data.success)return host;
lastError=Error(data.error||"Finalization failed (HTTP "+response.status+")");
if(response.status>=500||response.ok)throw lastError;
console.warn("Replay finalization unavailable on "+thovidReplayServerName(host)+"; trying another backup:",lastError.message);
}catch(error){
// A timeout can mean the server accepted the render but the reply was lost.
// Check the shared manifest before another POST; if unknown, retain for retry.
lastError=error;
for(const statusHost of thovidReplayHosts(host)){
try{const status=await thovidReplayStatus(job,statusHost);if(status&&thovidReplayFinalStates.has(status.status)&&Number(status.chunkExpected)===job.chunkCount)return statusHost;}catch{}
}
throw Error("Could not confirm whether finalization was accepted. Retry safely in a moment. "+error.message);
}
}
throw lastError||Error("No server accepted recording finalization.");
}
async function thovidWatchLiveFinalization(job,server){
thovidReplayWatchId=job.streamId;
for(let attempt=0;attempt<720&&thovidReplayWatchId===job.streamId;attempt++){
if(attempt)await new Promise(resolve=>setTimeout(resolve,15000));
if(thovidReplayWatchId!==job.streamId||thovidReplayJob)return;
for(const host of thovidReplayHosts(server)){
try{
const data=await thovidReplayStatus(job,host);
if(thovidReplayWatchId!==job.streamId||thovidReplayJob)return;
if(!data)continue;
server=host;
if(data.status==="complete"){
thovid$("live-upload-progress-bar").style.width="100%";
await thovidReplayForget(job);
thovid$("live-upload-text").textContent="MP4 ready. Your livestream recording is published on ThoVid.";
thovidStatus("Stream ended. Your MP4 recording is ready on ThoVid.");return;
}
thovid$("live-upload-text").textContent=thovidReplayStatusLabel(data)+". You can refresh or close this page."+(data.error?" "+data.error:"");
if(data.status==="needs-attention"){thovidStatus("Recording saved in Drive; conversion needs attention.");return;}
break;
}catch(error){console.warn("Live finalization status unavailable:",host,error.message);}
}
}
}

function thovidStopMedia(){
obsReset();
thovidCaptureWatch?.abort();
thovidReleaseBridge();
if(thovidDrawFrame)cancelAnimationFrame(thovidDrawFrame);thovidDrawFrame=0;
if(thovidDrawTimer){clearInterval(thovidDrawTimer);thovidDrawTimer=0;}
if(thovidVisibilityHandler){document.removeEventListener("visibilitychange",thovidVisibilityHandler);thovidVisibilityHandler=null;}
[thovidLiveStream,thovidCameraSource,thovidScreenSource,thovidMicSource].forEach(s=>s?.getTracks().forEach(t=>{try{t.stop()}catch{}}));
try{thovidDesktopSourceNode?.disconnect();thovidMicSourceNode?.disconnect();thovidDesktopGainNode?.disconnect();thovidMicGainNode?.disconnect();thovidAudioContext?.close();}catch{}
thovidAudioContext=thovidAudioDestination=thovidDesktopGainNode=thovidMicGainNode=thovidDesktopSourceNode=thovidMicSourceNode=null;
thovidLiveStream=thovidCameraSource=thovidScreenSource=thovidMicSource=null;thovidCanvas=null;thovidCanvasContext=null;
thovid$("live-desktop-audio-toggle").disabled=true;thovid$("live-desktop-audio-toggle").textContent="Mute desktop audio";thovid$("live-desktop-volume").disabled=true;thovid$("live-mic-volume").disabled=true;
if(thovidVideoElement){thovidVideoElement.srcObject=null;thovidVideoElement.remove();thovidVideoElement=null;}
thovid$("live-preview").srcObject=null;thovid$("live-preview").style.display="none";thovid$("live-offline-placeholder").style.display="grid";
thovidUpdateControls();}
function thovidClosePeers(){for(const pc of thovidPublisherPeers.values())try{pc.close()}catch{}thovidPublisherPeers.clear();try{thovidViewerPeer?.close()}catch{}thovidViewerPeer=null;thovidPendingIce=[];}
function thovidStartKeepAlive(){clearInterval(thovidKeepAliveTimer);thovidKeepAliveTimer=setInterval(()=>thovidSend({type:"ping"}),20000);}
function thovidStopKeepAlive(){clearInterval(thovidKeepAliveTimer);thovidKeepAliveTimer=0;}
// Detach first so the socket's own close handler knows this close was intentional and does not reconnect.
function thovidCloseSocket(){thovidStopKeepAlive();clearTimeout(thovidViewerRetryTimer);if(thovidLiveSocket){const socket=thovidLiveSocket;thovidLiveSocket=null;try{socket.close()}catch{}}}
function thovidStopChat(){thovidChatUnsub?.();thovidChatUnsub=null;thovid$("live-chat-panel").style.display="none";thovid$("live-chat-toolbar").style.display="none";thovid$("live-theatre-layout").classList.remove("chat-overlay-mode");thovid$("live-chat-preview-placeholder").style.display=thovidIsViewer?"none":"block";}
function thovidLiveMobile(){return /Android|iPhone|iPad|iPod/i.test(navigator.userAgent)||(navigator.platform==="MacIntel"&&navigator.maxTouchPoints>1);}
function thovidLiveCapabilities(){
const media=navigator.mediaDevices;
return {camera:!!media?.getUserMedia,screen:!!media?.getDisplayMedia,rtc:typeof RTCPeerConnection==="function",record:typeof MediaRecorder==="function"};
}
function thovidShouldRecord(){return true;}
function thovidLiveRecorderCandidates(){return ["video/mp4;codecs=avc1,mp4a.40.2","video/mp4;codecs=avc1.640028,mp4a.40.2","video/mp4;codecs=avc1.4D002A,mp4a.40.2","video/mp4;codecs=avc1.42E01E,mp4a.40.2","video/mp4"];}
function thovidCreateLiveRecorder(stream,options){
let error=null;
for(const mimeType of thovidLiveRecorderCandidates()){
if(typeof MediaRecorder.isTypeSupported==="function"&&!MediaRecorder.isTypeSupported(mimeType))continue;
try{const recorder=new MediaRecorder(stream,{...options,mimeType});if(recorder.mimeType&&!/^video\/mp4(?:;|$)/i.test(recorder.mimeType))continue;return recorder;}catch(e){error=e;}
}
throw new Error("Native MP4 recording is not available in this browser. Use an MP4-capable browser to go live. WebM fallback is disabled."+(error?" "+error.message:""));
}
function thovidUpdateControls(){const caps=thovidLiveCapabilities(),busy=thovidBroadcastActive||thovidLiveBusy||thovidEnding||!!thovidReplayJob;
obsButton.disabled=busy||obsVirtualBusy||!caps.rtc;
thovid$("obs-low-cpu").disabled=busy||!!obsInput;
thovid$("obs-virtual").disabled=busy||obsVirtualBusy||!!obsInput||!caps.camera||thovidLiveMobile();
thovid$("live-start-recording").textContent="Go Live";
thovid$("live-start-recording").disabled=(!caps.record&&thovidShouldRecord())||!caps.rtc||!thovidLiveStream||busy||obsVirtualBusy||!!obsInput&&!obsInput.ready;
const desktopTrack=thovidScreenSource?.getAudioTracks()[0],micTrack=thovidMicSource?.getAudioTracks()[0];
thovid$("live-desktop-audio-toggle").disabled=!desktopTrack;
thovid$("live-desktop-audio-toggle").textContent=desktopTrack?.enabled===false?"Unmute desktop audio":"Mute desktop audio";
thovid$("live-desktop-volume").disabled=!desktopTrack;thovid$("live-mic-volume").disabled=!micTrack;
thovid$("live-desktop-volume-label").textContent=thovid$("live-desktop-volume").value+"%";thovid$("live-mic-volume-label").textContent=thovid$("live-mic-volume").value+"%";
thovid$("live-camera-start").disabled=!caps.camera||!!thovidCameraSource||!!obsInput||obsVirtualBusy;
thovid$("live-camera-off").disabled=!thovidCameraSource;
const sourceLocked=!!obsInput||obsVirtualBusy||thovidLiveBusy||thovidBroadcastActive&&!thovidRecordBridge;
thovid$("live-camera-flip").disabled=!thovidCameraSource||sourceLocked;
thovid$("live-screen-start").disabled=sourceLocked||!caps.screen;
thovid$("live-screen-start").title=!caps.screen?"Screen sharing is not supported by this browser. Use your camera or OBS from a desktop.":sourceLocked?"Keep the current source during direct recording.":"Choose Entire Screen to follow window switches. Everything on that display will be visible.";
thovid$("live-screen-start").textContent=!caps.screen?"Screen sharing unavailable on this browser":thovidScreenSource?"Switch screen / audio":"Share screen + desktop audio";
thovid$("live-microphone-start").disabled=!caps.camera||!!thovidMicSource||!!obsInput;
thovid$("live-microphone-off").disabled=!thovidMicSource;
thovid$("live-camera-off").textContent=thovidCameraSource?.getVideoTracks().every(t=>!t.enabled)?"Turn camera on":"Turn camera off";
thovid$("live-microphone-off").textContent=thovidMicSource?.getAudioTracks().every(t=>!t.enabled)?"Unmute microphone":"Mute microphone";}
function thovidPrepareAudioContext(){
const AudioContextClass=window.AudioContext||window.webkitAudioContext;
if(!AudioContextClass)return false;
if(!thovidAudioContext||thovidAudioContext.state==="closed"){thovidAudioContext=new AudioContextClass();thovidAudioDestination=thovidAudioContext.createMediaStreamDestination();thovidDesktopGainNode=thovidAudioContext.createGain();thovidMicGainNode=thovidAudioContext.createGain();thovidDesktopGainNode.connect(thovidAudioDestination);thovidMicGainNode.connect(thovidAudioDestination);}
if(thovidAudioContext.state==="suspended")thovidAudioContext.resume().catch(error=>console.warn("Audio mixer resume:",error));
return true;
}
function thovidRebuildAudioMix(){
const desktopTrack=thovidScreenSource?.getAudioTracks()[0],micTrack=thovidMicSource?.getAudioTracks()[0];
// Keep one audio track for the whole broadcast so new sources can be enabled live.
if(!thovidPrepareAudioContext())return null;
try{thovidDesktopSourceNode?.disconnect();thovidMicSourceNode?.disconnect();}catch{}
thovidDesktopSourceNode=thovidMicSourceNode=null;
thovidDesktopGainNode.gain.setTargetAtTime(Number(thovid$("live-desktop-volume").value)/100,thovidAudioContext.currentTime,.025);
thovidMicGainNode.gain.setTargetAtTime(Number(thovid$("live-mic-volume").value)/100,thovidAudioContext.currentTime,.025);
if(desktopTrack&&desktopTrack.readyState==="live"){thovidDesktopSourceNode=thovidAudioContext.createMediaStreamSource(new MediaStream([desktopTrack]));thovidDesktopSourceNode.connect(thovidDesktopGainNode);}
if(micTrack&&micTrack.readyState==="live"){thovidMicSourceNode=thovidAudioContext.createMediaStreamSource(new MediaStream([micTrack]));thovidMicSourceNode.connect(thovidMicGainNode);}
thovidAudioContext.resume().catch(error=>console.warn("Audio mixer resume:",error));thovidUpdateControls();return thovidAudioDestination.stream.getAudioTracks()[0]||null;
}
function thovidToggleDesktopAudio(){const track=thovidScreenSource?.getAudioTracks()[0];if(!track)return showMessage("No desktop audio track was shared. Share your screen again and enable Share system audio in the browser dialog.");track.enabled=!track.enabled;thovidUpdateControls();}
function thovidSetAudioGain(kind,value){const gain=kind==="desktop"?thovidDesktopGainNode:thovidMicGainNode;if(gain&&thovidAudioContext)gain.gain.setTargetAtTime(Number(value)/100,thovidAudioContext.currentTime,.025);thovid$(kind==="desktop"?"live-desktop-volume-label":"live-mic-volume-label").textContent=value+"%";}
// WebRTC uses native tracks even while the page is hidden. MediaRecorder
// requires a fixed track set, so bridge source changes only for the recording.
let thovidRecordBridge=null,thovidCaptureWatch=null;
function thovidReleaseBridge(){
const bridge=thovidRecordBridge;
thovidRecordBridge=null;
if(!bridge)return;
bridge.reader?.cancel().catch(()=>{});
bridge.output.stop();
}
function thovidFeedRecording(track){
const reader=new MediaStreamTrackProcessor({track,maxBufferSize:1}).readable.getReader();
const bridge=thovidRecordBridge;
bridge.reader?.cancel().catch(()=>{});
bridge.reader=reader;
(async()=>{
try{
while(thovidRecordBridge===bridge&&reader===bridge.reader){
const {value:frame,done}=await reader.read();
if(done)break;
try{
if(thovidRecordBridge!==bridge||reader!==bridge.reader)break;
await bridge.writer.write(frame);
}finally{frame.close();}
}
}catch(error){
if(thovidRecordBridge===bridge&&reader===bridge.reader){
console.error("Recording video interrupted",error);
thovidStatus("Recording video interrupted. Try switching the shared source.",true);
}
}finally{reader.releaseLock();}
})();
}
function thovidRecordingVideo(track){
// OBS provides a fixed source, so no extra per-frame recording bridge is needed.
if(thovidLiveMode==="obs"||thovidLiveMode==="obs-camera")return track;
if(!window.MediaStreamTrackProcessor||!window.MediaStreamTrackGenerator)return track;
try{
const output=new MediaStreamTrackGenerator({kind:"video"});
thovidRecordBridge={output,writer:output.writable.getWriter(),reader:null};
thovidRecordBridge.writer.closed.catch(()=>{});
thovidFeedRecording(track);
return output;
}catch(error){
console.warn("Using direct recording",error);
thovidReleaseBridge();
return track;
}
}
function thovidResumeCapture(){
if(!thovidLiveStream)return;
const preview=thovid$("live-preview");
if(preview.srcObject&&preview.paused)preview.play().catch(()=>{});
if(["suspended","interrupted"].includes(thovidAudioContext?.state))
thovidAudioContext.resume().catch(error=>console.warn("Audio resume",error));
}
let thovidBackgroundViewer=null;
document.addEventListener("visibilitychange",()=>{
const player=thovid$("live-viewer-video");
if(document.hidden){
thovidBackgroundViewer=player&&!player.paused?player.srcObject:null;
return;
}
thovidResumeCapture();
const previous=thovidBackgroundViewer;
thovidBackgroundViewer=null;
if(previous&&player?.srcObject===previous&&player.paused&&thovidIsViewer){
player.play().catch(()=>{thovid$("live-viewer-status").textContent="Press play to resume live video.";});
}
});
window.addEventListener("focus",thovidResumeCapture);
window.addEventListener("pageshow",thovidResumeCapture);
document.addEventListener("resume",thovidResumeCapture);
function thovidWatchCapture(track){
thovidCaptureWatch?.abort();
thovidCaptureWatch=new AbortController();
const options={signal:thovidCaptureWatch.signal};
track.addEventListener("mute",()=>{
thovidStatus("Video capture paused by the browser. Restore the shared window or share the entire screen.",thovidBroadcastActive);
},options);
track.addEventListener("unmute",()=>{
thovidResumeCapture();
thovidStatus("Video capture resumed.",thovidBroadcastActive);
},options);
}
function thovidRenderPreview(){
const screenTrack=thovidScreenSource?.getVideoTracks()[0],camTrack=thovidCameraSource?.getVideoTracks()[0];
const primaryTrack=[screenTrack,camTrack].find(track=>track?.readyState==="live");
const preview=thovid$("live-preview");
if(!primaryTrack){
thovidCaptureWatch?.abort();
if(thovidBroadcastActive){thovidEndStream();return;}
thovidLiveStream=null;preview.srcObject=null;preview.style.display="none";
thovid$("live-offline-placeholder").style.display="grid";thovidUpdateControls();return;
}
const old=thovidLiveStream?.getVideoTracks()[0];
const audio=thovidRebuildAudioMix();
if(primaryTrack!==old){
thovidWatchCapture(primaryTrack);
if(thovidBroadcastActive){
if(!thovidRecordBridge){thovidEndStream();return;}
try{thovidFeedRecording(primaryTrack);}
catch(error){console.error("Cannot switch recording source",error);thovidEndStream();return;}
for(const pc of thovidPublisherPeers.values()){
const sender=pc.getSenders().find(s=>s.track?.kind==="video");
sender?.replaceTrack(primaryTrack).catch(error=>{
if(pc.connectionState==="closed")return;
console.warn("Live source switch failed",error);
thovidStatus("A viewer could not switch video sources. Ask them to rejoin.",true);
});
}
}
}
if(old!==primaryTrack||thovidLiveStream?.getAudioTracks()[0]!==audio){
thovidLiveStream=new MediaStream(audio?[primaryTrack,audio]:[primaryTrack]);
preview.srcObject=thovidLiveStream;
}
thovid$("live-offline-placeholder").style.display="none";
obsUpdatePreview();thovidUpdateControls();
}
function thovidWatchCamera(stream){
stream.getVideoTracks()[0].addEventListener("ended",()=>{
if(thovidCameraSource!==stream)return;
thovidCameraSource=null;thovidRenderPreview();
},{once:true});
}
async function thovidEnableScreen(){
if(!navigator.mediaDevices?.getDisplayMedia)return showMessage("Screen sharing needs HTTPS and a supported browser.");
try{
thovidPrepareAudioContext();
const stream=await navigator.mediaDevices.getDisplayMedia({video:{displaySurface:"monitor",frameRate:{ideal:25,max:30},width:{ideal:1920},height:{ideal:1080}},surfaceSwitching:"include",audio:true,systemAudio:"include",windowAudio:"system"});
// A background AudioContext may stay suspended until the next interaction.
if(obsInput||obsVirtualBusy||thovidLiveBusy||(thovidBroadcastActive&&!thovidRecordBridge)){stream.getTracks().forEach(t=>t.stop());return;}
const screenTrack=stream.getVideoTracks()[0];
if(!screenTrack){stream.getTracks().forEach(track=>track.stop());throw new Error("The browser did not provide a screen video track.");}
const previousScreen=thovidScreenSource;thovidScreenSource=stream;
const desktopAudio=stream.getAudioTracks().length>0;
console.info("ThoVid screen capture:",{audioTracks:stream.getAudioTracks().length,videoTracks:stream.getVideoTracks().length,displaySurface:screenTrack.getSettings?.().displaySurface,audioContextState:thovidAudioContext?.state});
screenTrack.addEventListener("ended",()=>{if(thovidScreenSource!==stream)return;thovidScreenSource=null;stream.getAudioTracks().forEach(t=>t.stop());thovidRenderPreview();},{once:true});
stream.getAudioTracks().forEach(track=>track.addEventListener("ended",()=>{if(thovidScreenSource!==stream)return;thovidRenderPreview();thovidStatus("Desktop audio sharing ended. Screen video is still active.",thovidBroadcastActive);}));

thovidLiveMode=thovidCameraSource?"screen-camera":"screen";thovidRenderPreview();
previousScreen?.getTracks().forEach(t=>t.stop());
if(screenTrack.getSettings?.().displaySurface==="window")thovidStatus("Sharing one window. Keep it open and unminimized. Choose Entire Screen to show other windows."+(desktopAudio?"":" Desktop audio unavailable."),thovidBroadcastActive);
else thovidStatus(desktopAudio?"Screen and desktop audio ready. Adjust desktop and microphone volumes separately.":"Screen ready, but the browser supplied no audio track. Choose Entire Screen and enable Share system audio, or choose a Chrome Tab and enable Share tab audio.",thovidBroadcastActive);
}catch(e){if(e.name!=="NotAllowedError")showMessage("Screen capture unavailable: "+e.message);}
}
async function thovidEnableCamera(){if(!navigator.mediaDevices?.getUserMedia)return showMessage("Camera needs HTTPS and a supported browser.");
try{thovidCameraSource=await navigator.mediaDevices.getUserMedia({video:{facingMode:{ideal:thovidCameraFacing},width:{ideal:1280},height:{ideal:720},frameRate:{ideal:24,max:30}},audio:false});thovidWatchCamera(thovidCameraSource);thovidLiveMode=thovidScreenSource?"screen-camera":"camera";thovidRenderPreview();thovidStatus("Camera ready. You can flip it or turn it off anytime.");}
catch(e){if(e.name!=="NotAllowedError")showMessage("Camera unavailable: "+e.message);}}
async function thovidFlipCamera(){if(!thovidCameraSource||!navigator.mediaDevices?.getUserMedia)return;const next=thovidCameraFacing==="user"?"environment":"user";
try{const replacement=await navigator.mediaDevices.getUserMedia({video:{facingMode:{ideal:next},width:{ideal:1280},height:{ideal:720},frameRate:{ideal:24,max:30}},audio:false});if(!thovidCameraSource||thovidLiveBusy||(thovidBroadcastActive&&!thovidRecordBridge)){replacement.getTracks().forEach(t=>t.stop());return;}
const previous=thovidCameraSource;
replacement.getVideoTracks()[0].enabled=previous?.getVideoTracks()[0]?.enabled??true;
thovidCameraSource=replacement;thovidCameraFacing=next;thovidWatchCamera(replacement);
thovidRenderPreview();previous?.getTracks().forEach(t=>t.stop());thovidStatus(next==="environment"?"Rear camera selected.":"Front camera selected.",thovidBroadcastActive);}
catch(error){showMessage("Could not switch camera: "+(error.message||"Camera unavailable."));}}
async function thovidEnableMic(){if(!navigator.mediaDevices?.getUserMedia)return showMessage("Microphone requires HTTPS.");
try{thovidMicSource=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:true,noiseSuppression:true},video:false});thovidRenderPreview();thovidUpdateControls();thovidStatus(thovidBroadcastActive?"Microphone enabled while live.":"Microphone enabled. You can mute it anytime.",thovidBroadcastActive);}
catch(e){if(e.name!=="NotAllowedError")showMessage("Microphone unavailable: "+e.message);}}
function thovidToggleCamera(){const t=thovidCameraSource?.getVideoTracks()[0];if(t){t.enabled=!t.enabled;thovidUpdateControls();}}
function thovidToggleMic(){const t=thovidMicSource?.getAudioTracks()[0];if(t){t.enabled=!t.enabled;thovidUpdateControls();}}
function thovidOpenLive(streamId=null){if(!currentUser)return showMessage("Sign in to watch or start a stream.");if(streamId&&thovidReplayJob)return showMessage("Finish saving your recording before watching another stream.");thovidSetSimpleUrl(streamId?"/live="+encodeURIComponent(streamId):"/live/create",false,{thovidRoute:true,type:"live",id:streamId||null});if(!streamId&&!currentChannelId)return showMessage("Create a channel first.");
if(thovidBroadcastActive&&streamId)return showMessage("End your own stream before watching another.");
if(streamId&&obsInput)thovidStopMedia();
thovidLiveMadeForKids=false;thovidIsViewer=!!streamId;showMainView("live-stream-view");
thovid$("live-creator-settings").style.display=streamId?"none":"block";thovid$("live-creator-buttons").style.display=streamId?"none":"flex";thovid$("live-share-area").style.display="none";
thovid$("live-viewer-area").style.display=streamId?"block":"none";thovid$("live-page-heading").textContent=streamId?"Watch live":"Go live";
thovid$("live-recording-status").style.display=streamId?"none":"block";thovid$("live-stage").style.display=streamId?"none":"block";
if(streamId){thovid$("live-status").style.display="inline-block";thovidJoinViewer(streamId);}else{thovidUpdateControls();void thovidReplayRefreshRecovery();}}
function thovidStartChat(streamId){
let tvPrivileges={};
if(currentUser)tvAction("chatAccess",streamId,"self",true).then(v=>{tvPrivileges=v;if(thovidLiveId===streamId)tvRefreshChat?.()}).catch(()=>{});
let tvRefreshChat=null;thovidStopChat();thovid$("live-chat-preview-placeholder").style.display="none";const panel=thovid$("live-chat-panel"),toolbar=thovid$("live-chat-toolbar"),el=thovid$("live-chat-messages"),form=thovid$("live-chat-form");panel.style.display="flex";toolbar.style.display="flex";thovid$("live-chat-toggle").textContent="Hide chat";
if(thovidLiveMadeForKids){el.textContent="Live chat is turned off for streams marked made for kids.";form.style.display="none";return;}
form.style.display="flex";el.textContent="Loading chat...";
thovidChatUnsub=onValue(query(ref(db,"liveChats/"+streamId),limitToLast(150)),snap=>{tvRefreshChat=()=>{const entries=Object.entries(snap.val()||{}).map(([key,v])=>({...v,key})).filter(v=>!tvBlocked(v.uid)).sort((a,b)=>Number(a.at||0)-Number(b.at||0));el.replaceChildren();if(!entries.length)el.textContent="No messages yet. Say hello!";for(const entry of entries){const row=document.createElement("div");row.className="live-chat-line";const name=document.createElement("strong");name.textContent=String(entry.name||"Viewer").slice(0,60);const body=document.createElement("span");body.textContent=String(entry.text||"").slice(0,400);row.append(name,body);if((tvPrivileges.owner||tvPrivileges.moderator)&&entry.uid!==currentUser?.uid){
row.append(tvButton("Remove",()=>tvAction("removeChat",streamId,entry.key,true)));
if(tvPrivileges.owner&&entry.uid)row.append(tvButton("Grant mod",()=>tvAction("chatRole",streamId,entry.uid,true)),tvButton("Revoke mod",()=>tvAction("chatRole",streamId,entry.uid,false)));
}el.append(row);}el.scrollTop=el.scrollHeight;};tvRefreshChat()},err=>{el.textContent="Chat unavailable. Check Firebase rules: "+err.message;});}
function thovidToggleLiveChat(){const panel=thovid$("live-chat-panel"),hidden=panel.style.display==="none"||!panel.style.display;panel.style.display=hidden?"flex":"none";thovid$("live-chat-toggle").textContent=hidden?"Hide chat":"Show chat";}
function thovidToggleChatOverlay(){const layout=thovid$("live-theatre-layout"),panel=thovid$("live-chat-panel");if(panel.style.display==="none")thovidToggleLiveChat();const overlay=layout.classList.toggle("chat-overlay-mode");thovid$("live-chat-overlay-toggle").textContent=overlay?"Move chat beside video":"Move chat over video";if(overlay){panel.style.left="12px";panel.style.top="12px";panel.style.right="auto";}else{panel.style.left="";panel.style.top="";panel.style.right="";}}
(function(){const panel=thovid$("live-chat-panel"),header=thovid$("live-chat-header"),layout=thovid$("live-theatre-layout");let drag=null;header.addEventListener("pointerdown",event=>{if(!layout.classList.contains("chat-overlay-mode")||event.target.closest("button,input,textarea"))return;const box=panel.getBoundingClientRect(),base=layout.getBoundingClientRect();drag={x:event.clientX,y:event.clientY,left:box.left-base.left,top:box.top-base.top};header.setPointerCapture?.(event.pointerId);event.preventDefault();});header.addEventListener("pointermove",event=>{if(!drag)return;const maxLeft=Math.max(0,layout.clientWidth-panel.offsetWidth),maxTop=Math.max(0,layout.clientHeight-panel.offsetHeight);panel.style.left=Math.max(0,Math.min(maxLeft,drag.left+event.clientX-drag.x))+"px";panel.style.top=Math.max(0,Math.min(maxTop,drag.top+event.clientY-drag.y))+"px";});const stop=()=>{drag=null;};header.addEventListener("pointerup",stop);header.addEventListener("pointercancel",stop);})();
thovid$("live-chat-toggle").addEventListener("click",thovidToggleLiveChat);thovid$("live-chat-overlay-toggle").addEventListener("click",thovidToggleChatOverlay);
thovid$("live-chat-form").addEventListener("submit",async e=>{e.preventDefault();const field=thovid$("live-chat-text"),msg=field.value.trim();if(!msg||!currentUser||!thovidLiveId||thovidLiveMadeForKids)return;
try{await tvPostLimit("chat");const item=push(ref(db,"liveChats/"+thovidLiveId));await set(item,{uid:currentUser.uid,name:(currentUser.email||"Viewer").split("@")[0].slice(0,60),text:msg.slice(0,400),at:Date.now()});field.value="";}catch(err){showMessage("Chat could not send: "+err.message);}});
let thovidDirectoryTimer=null,thovidDirectoryRows={};const thovidDirectoryOffline=new Set();
function thovidDirectory(){
if(document.body.dataset.page!=="index"&&location.pathname!=="/live")return;
thovidDirectoryUnsub?.();if(thovidDirectoryTimer)clearInterval(thovidDirectoryTimer);
const holder=thovid$("live-directory");
const render=()=>{
holder.replaceChildren();
const rows=Object.entries(thovidDirectoryRows).filter(([id,v])=>v&&v.active&&!thovidDirectoryOffline.has(id)).sort((a,b)=>Number(b[1].startedAt||0)-Number(a[1].startedAt||0));
if(!rows.length){holder.innerHTML='<p class="empty">No one is live right now.</p>';return;}
for(const [id,v] of rows){
const card=document.createElement("article");card.className="video live-card";card.style.display="block";
const img=document.createElement("img");img.className="thumbnail";img.style.width="100%";img.style.height="auto";img.style.aspectRatio="16/9";img.src=v.thumbnail||NO_THUMBNAIL;img.onerror=()=>{img.onerror=null;img.src=NO_THUMBNAIL;};
const badge=document.createElement("span");badge.className="live-card-badge";badge.textContent="● LIVE";
const title=document.createElement("h3");title.className="video-title";title.textContent=v.title||"Live stream";
const meta=document.createElement("div");meta.className="video-meta";meta.textContent=String(v.category||"Entertainment")+(v.madeForKids?" · Made for kids":" · Watch now · Live chat");
card.append(img,badge,title,meta);card.tabIndex=0;card.setAttribute("role","button");card.setAttribute("aria-label","Watch "+title.textContent);
card.onclick=()=>thovidOpenLive(id);card.onkeydown=e=>{if(e.key==="Enter"||e.key===" "){e.preventDefault();thovidOpenLive(id);}};holder.append(card);
}
};
const verify=async()=>{
if(document.hidden)return;
const entries=Object.entries(thovidDirectoryRows).filter(([id,v])=>v&&v.active&&v.liveServer);
await Promise.all(entries.map(async([id,v])=>{
// Ask ONLY the server hosting this stream (the old code asked up to six servers
// every 15 s per stream). A timeout, a sleeping server or a network blip must never
// hide a live stream: only an explicit "ended" answer does.
const host=String(v.liveServer).replace(/\/+$/,"");
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
try{
const response=await fetch(host+"/live/status/"+encodeURIComponent(id),{cache:"no-store",signal:controller.signal});
const status=await response.json().catch(()=>({}));
if(response.status===410||response.status===404||status.status==="ended")thovidDirectoryOffline.add(id);
else if(response.ok&&status.status==="live")thovidDirectoryOffline.delete(id);
}catch(error){/* unknown: keep showing it */}
finally{clearTimeout(timer);}
}));
render();
};
thovidDirectoryUnsub=onValue(ref(db,"activeLiveStreams"),snap=>{
thovidDirectoryRows=snap.val()||{};
for(const id of thovidDirectoryOffline)if(!thovidDirectoryRows[id]?.active)thovidDirectoryOffline.delete(id);
render();verify();
},err=>{holder.textContent="Could not load live streams. Check Firebase rules: "+err.message;});
thovidDirectoryTimer=setInterval(verify,30000);
}
function thovidAttachIce(pc,peer){pc.onicecandidate=e=>{if(e.candidate)thovidSend({type:"signal",to:peer,data:{type:"ice",candidate:e.candidate}});};}
function thovidMakeFallbackLiveThumbnail(){
// Capture the live preview directly; this is only a one-time thumbnail operation.
try{
const preview=thovid$("live-preview");
if(preview&&preview.readyState>=2&&preview.videoWidth){
const canvas=document.createElement("canvas");canvas.width=640;canvas.height=360;
const ctx=canvas.getContext("2d");if(!ctx)return "";
ctx.fillStyle="#202124";ctx.fillRect(0,0,640,360);
const scale=Math.min(640/preview.videoWidth,360/preview.videoHeight),w=preview.videoWidth*scale,h=preview.videoHeight*scale;
ctx.drawImage(preview,(640-w)/2,(360-h)/2,w,h);
return canvas.toDataURL("image/jpeg",.58);
}
}catch(err){console.warn("Could not capture automatic live thumbnail:",err);}
return "";
}
async function thovidHandlePublisherMessage(m){
if(m.type==="viewer-joined"){try{await thovidCreatePublisherPeer(m.clientId);}catch(e){console.warn("Could not create viewer connection:",e);}}
else if(m.type==="viewer-left"){const pc=thovidPublisherPeers.get(m.clientId);pc?.close();thovidPublisherPeers.delete(m.clientId);thovidRebalancePeers();}
else if(m.type==="signal"){const pc=thovidPublisherPeers.get(m.from);if(!pc)return;try{if(m.data?.type==="answer"){await pc.setRemoteDescription({type:"answer",sdp:m.data.sdp});for(const ice of (pc.__pendingRemoteIce||[]))await pc.addIceCandidate(ice).catch(()=>{});pc.__pendingRemoteIce=[];}else if(m.data?.type==="ice"){if(pc.remoteDescription)await pc.addIceCandidate(m.data.candidate).catch(()=>{});else(pc.__pendingRemoteIce??=[]).push(m.data.candidate);}}catch(e){console.warn("WebRTC signal error:",e);}}
else if(m.type==="stream-ended")thovidStatus("Live server ended stream.");
}
// Per-viewer bitrate cap (see THOVID_LIVE_PEER_BUDGET).
function thovidObsLowCpu(){return thovidLiveMobile()||(thovidLiveMode==="obs"||thovidLiveMode==="obs-camera")&&(obsInput?.lowCpu??thovid$("obs-low-cpu")?.checked??true);}
function thovidPerPeerBitrate(){const n=Math.max(1,thovidPublisherPeers.size);return Math.max(500000,Math.min(2500000,Math.floor(THOVID_LIVE_PEER_BUDGET/n)));}
async function thovidApplyPeerBitrate(pc){
try{
const target=thovidPerPeerBitrate();
for(const sender of pc.getSenders()){
if(!sender.track||sender.track.kind!=="video")continue;
const params=sender.getParameters();
if(!params.encodings||!params.encodings.length)params.encodings=[{}];
const obsLow=thovidObsLowCpu();
params.encodings[0].maxBitrate=obsLow?Math.min(target,1400000):target;
params.encodings[0].maxFramerate=obsLow?24:30;
if(obsLow){
const settings=sender.track.getSettings();
const preview=thovid$("live-preview");
const w=settings.width||preview.videoWidth||1280,h=settings.height||preview.videoHeight||720;
const long=Math.max(w,h),short=Math.min(w,h);
const crowded=thovidPublisherPeers.size>4;
params.encodings[0].scaleResolutionDownBy=Math.max(1,long/(crowded?960:1280),short/(crowded?540:720));
params.degradationPreference="maintain-framerate";
}
await sender.setParameters(params);
}
}catch(error){console.warn("Could not cap live bitrate:",error.message);}
}
function thovidRebalancePeers(){for(const pc of thovidPublisherPeers.values())void thovidApplyPeerBitrate(pc);}
// The signaling socket can drop (Render idle timeout, Wi-Fi blip, server restart). The
// video to viewers is peer-to-peer and survives that, so reconnect quietly and keep going.
async function thovidReconnectPublisher(server,streamId){
if(thovidReconnecting)return;thovidReconnecting=true;
try{
for(let attempt=0;attempt<14&&thovidBroadcastActive&&!thovidEnding&&thovidLiveId===streamId;attempt++){
thovidStatus("Live connection dropped. Reconnecting (try "+(attempt+1)+")…"+(thovidReplayEnabled?" Your recording keeps going.":""),true);
await new Promise(resolve=>setTimeout(resolve,Math.min(10000,Math.round(1000*Math.pow(1.6,attempt)))));
if(!thovidBroadcastActive||thovidEnding||thovidLiveId!==streamId)return;
let socket=null;
try{
const token=await currentUser.getIdToken();
socket=new WebSocket(server.replace(/^http/,"ws")+"/live-signal");
await new Promise((resolve,reject)=>{
const timer=setTimeout(()=>reject(new Error("Reconnect timed out")),20000);
socket.onopen=()=>socket.send(JSON.stringify({type:"auth",token,streamId,role:"publisher"}));
socket.onmessage=async ev=>{let m;try{m=JSON.parse(ev.data)}catch{return;}
if(m.type==="ready"){clearTimeout(timer);thovidLiveSocket=socket;thovidStartKeepAlive();resolve();}
else if(m.type==="error"){clearTimeout(timer);const error=new Error(m.message||"Reconnect refused");error.final=["ended","forbidden","missing"].includes(m.code);reject(error);}
else await thovidHandlePublisherMessage(m);};
socket.onerror=()=>{clearTimeout(timer);reject(new Error("Socket error"));};
socket.onclose=()=>{clearTimeout(timer);reject(new Error("Socket closed"));};
});
socket.onclose=()=>{if(thovidLiveSocket===socket&&thovidBroadcastActive&&!thovidEnding){thovidLiveSocket=null;thovidReconnectPublisher(server,streamId);}};
thovidRebalancePeers();
thovidStatus("Broadcasting live! Recording in MP4; your replay will be published automatically.",true);
return;
}catch(error){
try{socket?.close()}catch{}
console.warn("ThoVid live reconnect failed:",error.message);
if(error.final){thovidStatus("The live server ended this stream. Press End stream to finish.");return;}
}
}
if(thovidBroadcastActive&&!thovidEnding)thovidStatus("Could not reconnect to the live server. Press End stream to finish.");
}finally{thovidReconnecting=false;}
}
async function thovidConnectPublisher(){
if(location.origin==="null")throw new Error("Open ThoVid from its HTTPS website, not by double-clicking the HTML file.");
const token=await currentUser.getIdToken();let lastError=null;
for(const server of [...new Set([obsInput?.host,...THOVID_LIVE_SERVERS].filter(Boolean))]){let createdStreamId=null,socket=null;try{
await thovidLoadIceServers(server);thovidStatus("Connecting to "+new URL(server).hostname+"...");
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),45000);let response;
try{response=await fetch(server+"/live/create",{method:"POST",headers:{"Content-Type":"application/json","Authorization":"Bearer "+token},body:JSON.stringify({channelId:currentChannelId,title:thovidLiveTitle,description:thovidLiveDescription,category:thovidLiveCategory,madeForKids:thovidLiveMadeForKids}),signal:controller.signal});}finally{clearTimeout(timer);}
const data=await response.json().catch(()=>({}));if(!response.ok||!data.success||!data.streamId)throw new Error(data.error||"HTTP "+response.status+" from "+server);
createdStreamId=data.streamId;socket=new WebSocket(server.replace(/^http/,"ws")+"/live-signal");
await new Promise((resolve,reject)=>{let ready=false;const timeout=setTimeout(()=>{if(!ready)reject(new Error("WebSocket authentication timed out on "+new URL(server).hostname));},18000);
socket.onopen=()=>socket.send(JSON.stringify({type:"auth",token,streamId:createdStreamId,role:"publisher"}));
socket.onmessage=async ev=>{let m;try{m=JSON.parse(ev.data)}catch{return;}
if(m.type==="ready"){ready=true;clearTimeout(timeout);thovidLiveServer=server;thovidLiveId=createdStreamId;thovidLiveSocket=socket;thovidStartKeepAlive();resolve();}
else if(m.type==="error"){if(!ready){clearTimeout(timeout);reject(new Error(m.message||"Live server authentication failed"));}else showMessage(m.message||"Live server error");}
else await thovidHandlePublisherMessage(m);
};
socket.onerror=()=>{if(!ready){clearTimeout(timeout);reject(new Error("WebSocket connection failed on "+new URL(server).hostname));}else thovidStatus("Connection to live server interrupted.");};
socket.onclose=()=>{if(!ready){clearTimeout(timeout);reject(new Error("WebSocket closed before authentication on "+new URL(server).hostname));}else if(thovidBroadcastActive&&!thovidEnding&&thovidLiveSocket===socket){thovidLiveSocket=null;thovidReconnectPublisher(server,createdStreamId);}};
});
thovidRecordingServer=server;console.info("ThoVid livestream connected to",server);return;
}catch(error){lastError=error;try{socket?.close()}catch{}if(createdStreamId)fetch(server+"/live/end/"+encodeURIComponent(createdStreamId),{method:"POST",headers:{"Authorization":"Bearer "+token}}).catch(()=>{});console.warn("Live server unavailable; trying next backup:",server,error.message);}}
throw new Error("Could not connect to any of the "+THOVID_LIVE_SERVERS.length+" configured live servers. Last error: "+(lastError?.message||"Unknown connection error")+". Check that the selected Render service is awake, deployed with the live API, and returning CORS headers for https://thovid58.github.io.");
}
async function thovidCreatePublisherPeer(viewerId){if(!viewerId||thovidPublisherPeers.has(viewerId)||!thovidLiveStream)return;const pc=new RTCPeerConnection({iceServers:thovidIceServers});thovidPublisherPeers.set(viewerId,pc);thovidLiveStream.getTracks().forEach(t=>pc.addTrack(t,thovidLiveStream));thovidAttachIce(pc,viewerId);
pc.onconnectionstatechange=()=>{if(["failed","closed"].includes(pc.connectionState)&&thovidPublisherPeers.get(viewerId)===pc){thovidPublisherPeers.delete(viewerId);try{pc.close()}catch{}thovidRebalancePeers();}};
const offer=await pc.createOffer();await pc.setLocalDescription(offer);void thovidApplyPeerBitrate(pc);thovidRebalancePeers();thovidSend({type:"signal",to:viewerId,data:{type:"offer",sdp:offer.sdp}});}
async function thovidJoinViewer(streamId,isRetry){
if(!isRetry)thovidViewerRetries=0;thovidClosePeers();thovidCloseSocket();thovidStopChat();thovidLiveId=streamId;thovid$("live-viewer-video").srcObject=null;thovid$("live-viewer-status").textContent="Connecting to live stream...";
try{
const token=await currentUser.getIdToken();
const metaSnap=await get(ref(db,"activeLiveStreams/"+streamId));
const liveMeta=metaSnap.val()||{};
thovidLiveMadeForKids=liveMeta.madeForKids===true;thovidLiveCategory=String(liveMeta.category||"Entertainment");
const preferred=String(liveMeta.liveServer||"").replace(/\/+$/,"");
const servers=[preferred,...THOVID_LIVE_SERVERS].filter((v,i,a)=>v&&a.indexOf(v)===i);
let connected=false,lastError=null;
for(const server of servers){
let socket=null;
try{
await thovidLoadIceServers(server);
const infoRes=await fetch(server+"/live/status/"+encodeURIComponent(streamId),{cache:"no-store",signal:AbortSignal.timeout(20000)});
const info=await infoRes.json().catch(()=>({}));
if(info.liveServer&&info.liveServer.replace(/\/+$/,"")!==server&&!servers.includes(info.liveServer.replace(/\/+$/,""))){servers.splice(servers.indexOf(server)+1,0,info.liveServer.replace(/\/+$/,""));}
if(infoRes.status===410||info.status==="ended"){thovid$("live-viewer-status").textContent="This stream has ended.";return;}
if(!infoRes.ok&&infoRes.status!==409)throw new Error(info.error||"Stream unavailable on "+server);
thovid$("live-viewer-title").textContent=info.title||liveMeta.title||"Live stream";
socket=new WebSocket(server.replace(/^http/,"ws")+"/live-signal");
await new Promise((resolve,reject)=>{
let ready=false;
const timeout=setTimeout(()=>{if(!ready)reject(new Error("WebSocket timed out on "+server));},9000);
socket.onopen=()=>socket.send(JSON.stringify({type:"auth",token,streamId,role:"viewer"}));
socket.onmessage=async ev=>{
let m;try{m=JSON.parse(ev.data)}catch{return;}
if(m.type==="ready"){
ready=true;clearTimeout(timeout);thovidLiveServer=server;thovidLiveSocket=socket;thovidStartKeepAlive();
thovidStartChat(streamId);thovid$("live-viewer-status").textContent="Connected. Waiting for the live picture...";
thovidSend({type:"request-offer"});resolve();
}else if(m.type==="signal"&&m.data?.type==="offer"){
try{thovidViewerPeer?.close();thovidViewerPeer=new RTCPeerConnection({iceServers:thovidIceServers});thovidCurrentViewerId=m.from;const pc=thovidViewerPeer;pc.ontrack=e=>{const player=thovid$("live-viewer-video");if(pc!==thovidViewerPeer)return;player.autoplay=true;player.playsInline=true;if(!player.srcObject)player.muted=false;
player.controls=true;player.setAttribute("webkit-playsinline","");
const incoming=e.streams?.[0]||player.srcObject||new MediaStream();
if(!incoming.getTracks().includes(e.track))incoming.addTrack(e.track);
if(player.srcObject!==incoming)player.srcObject=incoming;
thovidViewerRetries=0;player.play().then(()=>{if(pc===thovidViewerPeer)thovid$("live-viewer-status").textContent="Watching live";}).catch(async()=>{if(pc!==thovidViewerPeer)return;player.muted=true;try{await player.play();if(pc===thovidViewerPeer)thovid$("live-viewer-status").textContent="Watching live — tap the speaker to enable sound.";}catch{if(pc===thovidViewerPeer)thovid$("live-viewer-status").textContent="Connected. Press play to start the video.";}});};
pc.onconnectionstatechange=()=>{if(pc.connectionState==="failed")thovid$("live-viewer-status").textContent="Peer connection failed. A TURN server may be needed on this network.";};
thovidAttachIce(pc,m.from);await pc.setRemoteDescription({type:"offer",sdp:m.data.sdp});for(const ice of thovidPendingIce.splice(0))await pc.addIceCandidate(ice).catch(()=>{});const answer=await pc.createAnswer();await pc.setLocalDescription(answer);thovidSend({type:"signal",to:m.from,data:{type:"answer",sdp:answer.sdp}});
}catch(e){thovid$("live-viewer-status").textContent="Playback connection error: "+e.message;}
}else if(m.type==="signal"&&m.data?.type==="ice"){if(thovidViewerPeer?.remoteDescription)await thovidViewerPeer.addIceCandidate(m.data.candidate).catch(()=>{});else thovidPendingIce.push(m.data.candidate);}
else if(m.type==="stream-ended"){thovidStopKeepAlive();thovidLiveSocket=null;thovid$("live-viewer-status").textContent="Stream ended.";thovid$("live-viewer-video").srcObject=null;thovidStopChat();}
else if(m.type==="publisher-reconnecting")thovid$("live-viewer-status").textContent="The broadcaster's connection dropped. Waiting for them to reconnect...";
else if(m.type==="error"){
if(!ready){clearTimeout(timeout);const error=new Error(m.message||"Live connection error");error.code=m.code;error.liveServer=String(m.liveServer||"").replace(/\/+$/,"");reject(error);}
else thovid$("live-viewer-status").textContent=m.message||"Live connection error";
}
};
socket.onerror=()=>{if(!ready){clearTimeout(timeout);reject(new Error("WebSocket connection failed on "+server));}};
socket.onclose=()=>{if(!ready){clearTimeout(timeout);reject(new Error("WebSocket closed before authentication on "+server));}else if(thovidLiveSocket===socket&&thovidIsViewer&&thovidLiveId===streamId){thovidLiveSocket=null;thovidStopKeepAlive();thovidViewerReconnect(streamId);}};
});
connected=true;break;
}catch(e){lastError=e;try{socket?.close();}catch{}console.warn("ThoVid viewer server failed; trying backup:",server,e.message||e);
// Wrong server: jump straight to the one that hosts the stream. Broadcaster mid-reconnect: wait and retry this server.
if(e.liveServer&&!servers.includes(e.liveServer))servers.splice(servers.indexOf(server)+1,0,e.liveServer);
if(e.code==="reconnecting"&&(thovidViewerRetries++)<8){thovid$("live-viewer-status").textContent="The broadcaster is reconnecting. Retrying...";await new Promise(resolve=>setTimeout(resolve,4000));servers.splice(servers.indexOf(server)+1,0,server);}
if(e.code==="ended"||e.code==="not-live"){thovid$("live-viewer-status").textContent=e.message;return;}}
}
if(!connected)throw lastError||new Error("No livestream server could be reached.");
}catch(e){thovid$("live-viewer-status").textContent="Unable to watch: "+e.message;}
}
function thovidViewerReconnect(streamId){
if(thovidViewerRetries>=8){thovid$("live-viewer-status").textContent="Lost connection to the stream. Reload the page to try again.";return;}
thovidViewerRetries++;
thovid$("live-viewer-status").textContent="Connection lost. Reconnecting to the live stream...";
clearTimeout(thovidViewerRetryTimer);
thovidViewerRetryTimer=setTimeout(()=>{if(thovidIsViewer&&thovidLiveId===streamId&&!thovidLiveSocket)void thovidJoinViewer(streamId,true);},Math.min(8000,1500*thovidViewerRetries));
}
async function thovidLoadThumbnail(file){if(!file){thovidThumbnail="";thovid$("live-thumbnail-preview").removeAttribute("src");thovid$("live-thumbnail-preview").style.display="none";return;}
if(!file.type||!file.type.startsWith("image/")){showMessage("Select a PNG, JPG, or WebP image for the thumbnail.");thovid$("live-thumbnail-file").value="";return;}
const img=new Image();const url=URL.createObjectURL(file);try{await new Promise((resolve,reject)=>{img.onload=resolve;img.onerror=reject;img.src=url;});const canvas=document.createElement("canvas");canvas.width=640;canvas.height=360;canvas.getContext("2d").drawImage(img,0,0,640,360);thovidThumbnail=canvas.toDataURL("image/jpeg",.65);if(thovidThumbnail.length>180000)throw new Error("Thumbnail is too large. Try a smaller image.");thovid$("live-thumbnail-preview").src=thovidThumbnail;thovid$("live-thumbnail-preview").style.display="block";}catch(e){thovidThumbnail="";thovid$("live-thumbnail-file").value="";thovid$("live-thumbnail-preview").removeAttribute("src");thovid$("live-thumbnail-preview").style.display="none";showMessage(e.message||"Could not read thumbnail.");}finally{URL.revokeObjectURL(url);}}
thovid$("live-thumbnail-file").addEventListener("change",e=>thovidLoadThumbnail(e.target.files?.[0]));
// OBS supplies the screen and desktop audio tracks to the existing live mixer.
let obsInput=null;
const liveDeviceHelp=document.createElement("p");
liveDeviceHelp.id="live-device-support";
liveDeviceHelp.style.cssText="margin:8px 0;font-size:13px";
const liveCaps=thovidLiveCapabilities();
liveDeviceHelp.textContent=(thovidLiveMobile()?"Phone/tablet: ":"Device support: ")+(liveCaps.rtc?"Live viewing supported. ":"WebRTC unavailable. ")+(liveCaps.rtc&&liveCaps.camera&&liveCaps.record?"Camera and microphone streaming supported with permission. ":"Camera streaming unavailable in this browser. ")+(liveCaps.screen?"Screen sharing supported. ":"Screen sharing unavailable. ")+(thovidLiveMobile()?"OBS Studio runs on a computer. Keep this page open and the screen awake while broadcasting.":"");
thovid$("live-screen-start").parentElement.before(liveDeviceHelp);
const obsPanel=document.createElement("fieldset");
obsPanel.style.cssText="margin:12px 0;padding:10px;border:1px solid #999;min-width:0";
obsPanel.innerHTML=`<legend><b>OBS Studio</b></legend>
<button type="button" id="obs-connect">Connect to OBS</button>
<label style="display:block;margin:6px 0"><input type="checkbox" id="obs-low-cpu" checked> Low CPU mode (recommended)</label>
<small>In OBS Settings → Video, set Output (Scaled) Resolution to 1280×720 and FPS to 30. Use a hardware H.264 encoder if available, with 1500–2500 kbps.</small>
<p style="margin:6px 0"><small>All livestreams are automatically recorded and saved as MP4. Recording may increase CPU use; low CPU mode and pausing the preview remain available.</small></p>
<label style="display:block"><input type="checkbox" id="obs-hide"> Pause ThoVid preview to save CPU (OBS only)</label>
<details style="margin:8px 0"><summary>Same-PC connection troubleshooting</summary><button type="button" id="obs-local">Enable local connection</button><small style="display:block">If OBS runs on this computer, this option requests temporary microphone permission so the browser can offer local network addresses to your OBS app. The microphone is stopped immediately; its audio is not streamed.</small><span id="obs-local-status" role="status"></span></details>
<span id="obs-status" role="status">Connect to generate a private OBS key automatically.</span>
<details><summary>OBS connection details</summary><pre id="obs-diagnostic" style="white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px">No connection attempt yet.</pre><button type="button" id="obs-copy-diagnostic">Copy connection details</button></details>
<div id="obs-settings" hidden>
<p>In OBS, open Settings → Stream and select <b>WHIP</b>. Paste both values below. Keep the token private.</p>
<label class="live-field">Server <input readonly id="obs-server"></label>
<button type="button" data-copy="obs-server">Copy server</button>
<label class="live-field">Private stream key (Bearer Token) <input type="password" readonly autocomplete="off" id="obs-token"></label>
<button type="button" data-copy="obs-token">Copy private key</button>
<p>Click Apply, then Start Streaming in OBS. Check your preview here before clicking Go Live. Keep this tab open. Use End stream here before stopping OBS.</p>
</div>
<details${thovidLiveMobile()?' hidden':''}><summary>Use OBS Virtual Camera instead</summary><p>Click Start Virtual Camera in OBS, then connect below. Allow camera access so ThoVid can find OBS. Video only. Use Enable microphone for audio.</p><button type="button" id="obs-virtual">Use OBS Virtual Camera</button></details>`;
thovid$("live-screen-start").parentElement.before(obsPanel);
const obsButton=thovid$("obs-connect"),obsStatus=thovid$("obs-status");
thovid$("obs-local").onclick=async()=>{
const status=thovid$("obs-local-status"),button=thovid$("obs-local");
if(obsInput?.pc||thovidBroadcastActive||thovidLiveBusy||thovidEnding){status.textContent="Stop OBS before preparing a new connection.";return;}
if(!navigator.mediaDevices?.getUserMedia){status.textContent="Microphone permissions are unavailable in this browser.";return;}
button.disabled=true;
try{
const granted=await navigator.mediaDevices.getUserMedia({audio:true,video:false});
granted.getTracks().forEach(t=>t.stop());
status.textContent="Permission granted. Start Streaming in OBS. The browser can now offer local candidates if supported.";
}catch(error){status.textContent="Permission unavailable: "+error.name+". You can still try the normal OBS connection.";}
finally{button.disabled=false;}
};
thovid$("obs-copy-diagnostic").onclick=async()=>{
const button=thovid$("obs-copy-diagnostic");
try{await navigator.clipboard.writeText(thovid$("obs-diagnostic").textContent);button.textContent="Copied";}
catch{button.textContent="Select and copy the details above.";}
setTimeout(()=>button.textContent="Copy connection details",1800);
};
for(const btn of obsPanel.querySelectorAll("[data-copy]")){
btn.onclick=async()=>{
const field=thovid$(btn.dataset.copy),label=btn.textContent;
try{await navigator.clipboard.writeText(field.value);btn.textContent="Copied";}
catch{field.focus();field.select();btn.textContent="Press Ctrl+C or ⌘C";}
setTimeout(()=>btn.textContent=label,1800);
};
}
function obsPreviewPaused(){return thovidLiveMode==="obs"&&!!obsInput?.ready&&thovid$("obs-hide").checked;}
function obsUpdatePreview(){
const preview=thovid$("live-preview");
preview.muted=true;preview.playsInline=true;preview.setAttribute("webkit-playsinline","");
if(obsPreviewPaused()){preview.pause();preview.srcObject=null;preview.style.display="none";return;}
if(preview.srcObject!==thovidLiveStream)preview.srcObject=thovidLiveStream;
preview.style.display="block";preview.play().catch(()=>{});
}
thovid$("obs-hide").onchange=()=>{if(obsInput?.ready)obsUpdatePreview();};
function obsReset(message="Use your OBS scenes and audio mix."){
const state=obsInput;
obsInput=null;
clearInterval(state?.ping);
clearTimeout(state?.timeout);
clearTimeout(state?.grace);
state?.abort?.abort();
if(state?.http)void obsCloseHttp(state.http);
state?.ws?.close();
state?.pc?.close();
thovid$("obs-token").value="";
thovid$("obs-settings").hidden=true;
obsButton.textContent="Connect to OBS";
obsStatus.textContent=message;
}
function obsWaitAgain(state,message){
if(state!==obsInput)return;
if(thovidBroadcastActive||thovidLiveBusy||thovidEnding){obsLost(state,message);return;}
clearTimeout(state.grace);clearTimeout(state.timeout);
const pc=state.pc;
state.pc=null;state.ready=false;state.retrying=false;
if(pc){pc.onconnectionstatechange=null;pc.oniceconnectionstatechange=null;pc.ontrack=null;pc.close();}
state.stream?.getTracks().forEach(t=>{t.onended=null;t.onunmute=null;t.stop();});
state.stream=null;
thovidScreenSource=null;thovidLiveStream=null;
const preview=thovid$("live-preview");
preview.pause();preview.srcObject=null;preview.style.display="none";
thovid$("live-offline-placeholder").style.display="grid";
thovidReleaseBridge();
thovid$("obs-token").value=state.key;
thovid$("obs-settings").hidden=false;
const reason=state.retryReason;state.retryReason=null;
if(state.diagnostic){state.diagnostic.stage="Ready to retry";state.diagnostic.error=reason||message;obsShowDiagnostic(state.diagnostic);}
obsStatus.textContent=(reason&&reason!==message?reason+" "+message:message)+" Your key is still valid. Click Start Streaming again in OBS.";
thovidUpdateControls();
}
async function obsRetry(state,message){
if(state!==obsInput||state.retrying)return;
if(state.version<3||thovidBroadcastActive||thovidLiveBusy||thovidEnding){obsLost(state,message);return;}
state.retrying=true;state.retryReason=message;
if(state.diagnostic){state.diagnostic.stage="Connection failed";state.diagnostic.error=message;obsShowDiagnostic(state.diagnostic);}
obsStatus.textContent=message+" Waiting for OBS to reconnect…";
try{
if(state.http){
const res=await fetch(state.http.url+"/retry",{method:"POST",headers:{Authorization:"Bearer "+state.http.controlKey},signal:obsTimeout(state.abort.signal,10000)});
if(!res.ok)throw Error("HTTP "+res.status);
}else if(state.ws?.readyState===1)state.ws.send('{"type":"retry"}');
else throw Error("Control connection disconnected");
}catch(error){obsLost(state,message+" "+error.message);}
}
function obsLost(state,message){
if(state!==obsInput)return;
if(state.diagnostic){state.diagnostic.stage="Disconnected";state.diagnostic.error=message;obsShowDiagnostic(state.diagnostic);}
if(thovidBroadcastActive){thovidEndStream();obsStatus.textContent=message;return;}
thovidStopMedia();
obsStatus.textContent=message;
}
function obsCandidateInfo(sdp=""){
const rows=String(sdp||"").split(/\r?\n/).filter(l=>l.startsWith("a=candidate:"));
let direct=0,mdns=0,srflx=0,relay=0;
for(const row of rows){
const parts=row.split(/\s+/),type=parts[parts.indexOf("typ")+1];
if(type==="host"){if(/\.local\.?$/i.test(parts[4]||""))mdns++;else direct++;}
else if(type==="srflx")srflx++;else if(type==="relay")relay++;
}
return {total:rows.length,direct,mdns,srflx,relay};
}
function obsShowDiagnostic(data){
const el=thovid$("obs-diagnostic");
if(!el)return;
el.textContent=JSON.stringify(data,null,2);
}
function obsPeerConnected(pc){return pc?.connectionState?pc.connectionState==="connected":["connected","completed"].includes(pc?.iceConnectionState);}
async function obsOffer(state,sdp){
const started=performance.now();
state.diagnostic={server:new URL(state.host).hostname,stage:"Offer received",turnConfigured:!!state.diagnostic?.turnConfigured,offer:obsCandidateInfo(sdp)};obsShowDiagnostic(state.diagnostic);
const pc=state.pc=new RTCPeerConnection({iceServers:thovidIceServers,bundlePolicy:"max-bundle"});
const stream=state.stream=new MediaStream();
obsStatus.textContent="Connecting OBS video…";
clearTimeout(state.timeout);
state.timeout=setTimeout(()=>obsRetry(state,"No OBS video arrived. Check OBS output and network."),45000);
function ready(){
const video=stream.getVideoTracks()[0];
if(state!==obsInput||state.pc!==pc||state.ready||!obsPeerConnected(pc)||!video||video.muted)return;
state.ready=true;
if(state.diagnostic){state.diagnostic.stage="Video connected";obsShowDiagnostic(state.diagnostic);}
clearTimeout(state.timeout);
thovid$("obs-settings").hidden=true;
thovid$("obs-token").value="";
thovidScreenSource=stream;
thovidLiveMode="obs";
thovidRenderPreview();
obsStatus.textContent="OBS connected. "+(stream.getAudioTracks().length?"Adjust OBS audio with Desktop volume.":"No audio track.")+" Keep this tab open.";
thovidStatus(obsPreviewPaused()?"OBS connected with preview paused. Click Go Live when ready.":"Check the OBS preview, then click Go Live.");
}
pc.ontrack=({track})=>{
stream.addTrack(track);
track.onunmute=ready;
if(track.kind==="video")track.onended=()=>{if(state.pc===pc)void obsRetry(state,"OBS video ended.");};
};
pc.onconnectionstatechange=()=>{
if(state!==obsInput||state.pc!==pc)return;
if(state.diagnostic){state.diagnostic.ice=pc.iceConnectionState||"unknown";state.diagnostic.peer=pc.connectionState||"unknown";obsShowDiagnostic(state.diagnostic);}
clearTimeout(state.grace);
if(pc.connectionState==="failed"||pc.iceConnectionState==="failed")void obsRetry(state,"OBS media connection failed. Check network or TURN.");
if(pc.connectionState==="disconnected"||pc.iceConnectionState==="disconnected")state.grace=setTimeout(()=>obsRetry(state,"OBS disconnected."),10000);
ready();
};
pc.oniceconnectionstatechange=pc.onconnectionstatechange;
await pc.setRemoteDescription({type:"offer",sdp});
for(const transceiver of pc.getTransceivers())transceiver.direction="recvonly";
await pc.setLocalDescription(await pc.createAnswer());
// OBS's WHIP HTTP request can time out after 8 seconds. Reserve time for
// both signaling HTTP hops; do not wait for every slow STUN probe.
if(pc.iceGatheringState!=="complete")await new Promise(resolve=>{
let settled=false,earlyTimer=0;
const finish=()=>{
if(settled)return;settled=true;
clearTimeout(timer);clearTimeout(earlyTimer);
pc.removeEventListener?.("icecandidate",check);
pc.removeEventListener?.("icegatheringstatechange",check);
pc.onicegatheringstatechange=null;resolve();
};
const timer=setTimeout(finish,Math.max(200,Math.min(3200,4500-(performance.now()-started))));
function check(){
if(pc.iceGatheringState==="complete")return finish();
const info=obsCandidateInfo(pc.localDescription?.sdp);
if((info.direct||info.relay||info.srflx)&&!earlyTimer)earlyTimer=setTimeout(finish,250);
}
pc.addEventListener?.("icecandidate",check);
pc.onicegatheringstatechange=check;
check();
});
if(state!==obsInput||state.pc!==pc)return;
const answer=pc.localDescription.sdp;
state.diagnostic.answer=obsCandidateInfo(answer);state.diagnostic.answerMs=Math.round(performance.now()-started);state.diagnostic.stage="Sending WHIP answer";obsShowDiagnostic(state.diagnostic);
if(!/^a=candidate:/m.test(answer))throw new Error("No usable WebRTC candidates were gathered. Check your network and TURN configuration.");
if(!/^m=video [1-9]/m.test(answer)&&!/^m=video 0[^\r\n]*\r?\n(?:(?!m=)[^\r\n]*\r?\n)*a=bundle-only/m.test(answer))throw new Error("Browser did not accept OBS video. Use H.264 in OBS.");
await obsSendAnswer(state,{type:"answer",sdp:answer});
if(state!==obsInput||state.pc!==pc)return;
state.diagnostic.stage=state.ready?"Video connected":"Answer sent; waiting for media";state.diagnostic.answerSentMs=Math.round(performance.now()-started);obsShowDiagnostic(state.diagnostic);
obsStatus.textContent=state.ready?obsStatus.textContent:"OBS offer accepted. Waiting for video…";
}
// Check every configured media server, and only send credentials to one that
// explicitly advertises OBS support. Keep trying if its WebSocket fails.
async function obsOpenSocket(server,token,state){
return new Promise((resolve,reject)=>{
const ws=new WebSocket(server.replace(/^http/,"ws")+"/live/obs");
state.ws=ws;
let done=false;
const signal=state.abort.signal;
const timer=setTimeout(()=>fail("OBS handshake timed out"),30000);
const cancel=()=>fail("Cancelled");
function cleanup(){clearTimeout(timer);signal.removeEventListener("abort",cancel);}
function fail(message){
if(done)return;
done=true;cleanup();
ws.onclose=ws.onerror=ws.onmessage=ws.onopen=null;
try{ws.close();}catch{}
reject(new Error(message));
}
signal.addEventListener("abort",cancel,{once:true});
if(signal.aborted)return cancel();
ws.onopen=()=>ws.send(JSON.stringify({token,channelId:state.channel,replaceActive:state.replaceActive}));
ws.onerror=()=>fail("WebSocket connection failed");
ws.onclose=e=>fail(e.reason==="An OBS session is already open."?"Close the previous ThoVid live tab or end its stream, then request another key.":e.reason||"WebSocket closed before OBS authorization");
ws.onmessage=e=>{
let msg;
try{msg=JSON.parse(e.data);}catch{return fail("Invalid OBS response");}
if(msg.type==="error")return fail(msg.message||"OBS authorization failed");
if(msg.type!=="ready"||typeof msg.key!=="string"||!/^[a-f0-9]{64}$/i.test(msg.key))return fail("Invalid OBS authorization response");
if(done)return;
done=true;cleanup();
resolve({ws,key:msg.key,iceServers:msg.iceServers,version:msg.obsVersion||1,expiresAt:msg.expiresAt});
};
});
}
async function obsCloseHttp(http){
try{await fetch(http.url,{method:"DELETE",headers:{Authorization:"Bearer "+http.controlKey},keepalive:true,cache:"no-store",signal:AbortSignal.timeout(8000)});}catch{}
}
function obsTimeout(signal,ms){
const timeout=AbortSignal.timeout(ms);
return AbortSignal.any?AbortSignal.any([signal,timeout]):timeout;
}
async function obsOpenConnection(server,token,state,config={}){
// The HTTP control channel avoids a WebSocket-only authorization failure.
// Older backends remain usable through their original WebSocket endpoint.
if(!config.obsHttp&&obsTabs){
obsTabs.postMessage({type:"release",uid:state.uid,host:server});
await new Promise(resolve=>setTimeout(resolve,350));
if(state.abort.signal.aborted)throw new Error("Cancelled");
}
if(config.obsHttp===true){
let res;
try{
res=await fetch(server+"/live/obs/session",{method:"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},body:JSON.stringify({channelId:state.channel,replaceActive:state.replaceActive}),signal:obsTimeout(state.abort.signal,65000),cache:"no-store"});
}catch(error){if(state.abort.signal.aborted)throw error;console.warn("OBS HTTPS control unavailable on "+server);}
if(res&&![404,405,501].includes(res.status)&&!(res.ok&&res.headers.get("content-type")?.includes("text/html"))){
const msg=await res.json().catch(()=>({}));
if(!res.ok)throw new Error(msg.error||"OBS key request failed (HTTP "+res.status+").");
if(!/^[a-f0-9]{64}$/.test(msg.key||"")||!/^[a-f0-9]{32}$/.test(msg.controlId||"")||!/^[a-f0-9]{64}$/.test(msg.controlKey||""))throw new Error("Invalid OBS key response.");
const http={url:server+"/live/obs/session/"+msg.controlId,controlKey:msg.controlKey};
if(state.abort.signal.aborted){void obsCloseHttp(http);throw new Error("Cancelled");}
state.http=http;
return {http,key:msg.key,iceServers:msg.iceServers,version:msg.obsVersion||1,expiresAt:msg.expiresAt};
}
}
return obsOpenSocket(server,token,state);
}
async function obsSendAnswer(state,message){
if(state.http){
const res=await fetch(state.http.url+"/answer",{method:"POST",headers:{Authorization:"Bearer "+state.http.controlKey,"Content-Type":"application/json"},body:JSON.stringify(message),signal:obsTimeout(state.abort.signal,10000)});
if(!res.ok)throw new Error("OBS answer was rejected (HTTP "+res.status+").");
}else if(state.ws?.readyState===1)state.ws.send(JSON.stringify(message));
else throw new Error("OBS control channel disconnected.");
}
async function obsRemoteIce(state,fragment){
const pc=state.pc;
if(!pc?.remoteDescription||typeof fragment!=="string")return;
let mid=null,ufrag=null;
const bundle=pc.remoteDescription.sdp.match(/^a=group:BUNDLE\s+(\S+)/m)?.[1];
for(const line of fragment.split(/\r?\n/)){
if(line.startsWith("a=mid:"))mid=line.slice(6);
if(line.startsWith("a=ice-ufrag:"))ufrag=line.slice(12);
if(line.startsWith("a=candidate:")||line==="a=end-of-candidates"){
const sdpMid=mid||bundle;
if(!sdpMid)continue;
try{await pc.addIceCandidate({candidate:line==="a=end-of-candidates"?"":line.slice(2),sdpMid,...(ufrag?{usernameFragment:ufrag}:{})});}catch(error){console.warn("OBS ICE candidate rejected:",error.name);}
}
}
}
async function obsHandleEvent(state,msg){
if(state!==obsInput)return;
if(msg.type==="offer"){
try{await obsOffer(state,msg.sdp);}catch(error){
if(state===obsInput){if(state.version>=3){await obsRetry(state,"OBS video negotiation failed: "+error.message);}else obsLost(state,"OBS video negotiation failed: "+error.message+" Generate a new key.");}
}
}else if(msg.type==="attempt-ended"){obsWaitAgain(state,msg.message||"OBS stopped.");}else if(msg.type==="ice")await obsRemoteIce(state,msg.fragment);
else if(msg.type==="ended"||msg.type==="error"){if(msg.type==="ended")state.http=null;obsLost(state,msg.message||"OBS stopped.");}
}
async function obsPoll(state){
let after=0,failures=0;
while(state===obsInput&&!state.abort.signal.aborted){
try{
const res=await fetch(state.http.url+"/events?after="+after,{headers:{Authorization:"Bearer "+state.http.controlKey},cache:"no-store",signal:obsTimeout(state.abort.signal,30000)});
if([401,410].includes(res.status)){obsLost(state,"OBS key expired or was reset. Generate a new key.");return;}
if(!res.ok)throw new Error("HTTP "+res.status);
const data=await res.json();
failures=0;
for(const message of data.events||[]){
if(state!==obsInput)return;
if(Number(message.seq)<=after)continue;
after=Number(message.seq)||after;
await obsHandleEvent(state,message);
}
}catch(error){
if(state!==obsInput||state.abort.signal.aborted)return;
if(++failures>=4&&!(state.ready&&state.pc?.connectionState==="connected")){obsLost(state,"OBS HTTPS connection stopped: "+error.message);return;}
await new Promise(resolve=>setTimeout(resolve,Math.min(10000,2000*failures)));
}
}
}
async function obsFindConnection(state,token){
const signal=state.abort.signal;
const probeAbort=new AbortController();
const cancel=()=>probeAbort.abort();
signal.addEventListener("abort",cancel,{once:true});
if(signal.aborted)cancel();
const timeout=setTimeout(cancel,65000);
const rows=THOVID_LIVE_SERVERS.map((server,i)=>({server,number:i+1,status:"Checking"}));
const pending=new Map(rows.map(row=>[row.number,(async()=>{
try{
const response=await fetch(row.server+"/live/config",{signal:probeAbort.signal,cache:"no-store"});
if(!response.ok){row.status="HTTP "+response.status;return {row};}
const config=await response.json();
if(config.whip!==true){row.status="WHIP not deployed or disabled";return {row};}
row.status="WHIP available";
return {row,config};
}catch(error){
row.status=error.name==="AbortError"?"Timed out or cancelled":"Network/CORS or invalid response";
return {row};
}
})()]));
let compatible=0;
try{
while(pending.size&&!signal.aborted){
const {row,config}=await Promise.race(pending.values());
pending.delete(row.number);
if(!config)continue;
compatible++;row.whip=true;
obsStatus.textContent="Requesting a private OBS key from an available server…";
try{
const connection=await obsOpenConnection(row.server,token,state,config);
if(signal.aborted||obsInput!==state){connection.ws?.close();if(connection.http)void obsCloseHttp(connection.http);throw new Error("Cancelled");}
row.status="Connected";
return {...connection,host:row.server,config};
}catch(error){row.status=error.message;}
}
if(signal.aborted)throw new Error("Cancelled");
if(compatible)throw new Error("OBS key request failed. "+rows.filter(r=>r.whip).map(r=>"Server "+r.number+": "+r.status).slice(0,9).join(" | "));
const reachable=rows.filter(r=>r.status==="WHIP not deployed or disabled").length;
throw new Error("No OBS-enabled ThoVid server is available ("+reachable+" of "+rows.length+" responded without WHIP). The server update must be deployed on an active server.");
}finally{
clearTimeout(timeout);cancel();
signal.removeEventListener("abort",cancel);
console.table(rows.map(r=>({server:"Server "+r.number,url:r.server,status:r.status})));
}
}
obsButton.onclick=()=>obsConnect();
const obsTabs=typeof BroadcastChannel==="function"?new BroadcastChannel("thovid-obs-session"):null;
if(obsTabs)obsTabs.onmessage=({data})=>{
if(data?.type==="release"&&obsInput?.uid===data.uid&&obsInput.host===data.host&&!obsInput.pc&&!thovidBroadcastActive&&!thovidLiveBusy&&!thovidEnding)
obsLost(obsInput,"Another ThoVid tab requested a new OBS key.");
};
async function obsConnect(){
if(thovidBroadcastActive||thovidLiveBusy||thovidEnding)return;
if(obsInput){thovidStopMedia();return;}
if(!currentUser||!currentChannelId)return showMessage("Sign in and select your channel first.");
if(thovidScreenSource||thovidCameraSource||thovidMicSource)thovidStopMedia();
thovidPrepareAudioContext();
const state=obsInput={channel:currentChannelId,uid:currentUser.uid,abort:new AbortController(),replaceActive:false,lowCpu:thovid$("obs-low-cpu").checked};
obsButton.textContent="Disconnect OBS";
obsStatus.textContent="Finding an available OBS server (checking all "+THOVID_LIVE_SERVERS.length+" servers)…";
thovidUpdateControls();
try{
const token=await currentUser.getIdToken(true);
if(obsInput!==state)return;
if(currentUser?.uid!==state.uid||currentChannelId!==state.channel)throw new Error("Channel changed. Reconnect OBS.");
const {ws,http,key,host,config,iceServers,version,expiresAt}=await obsFindConnection(state,token);
if(obsInput!==state){ws?.close();if(http)void obsCloseHttp(http);return;}
state.host=host;state.key=key;state.version=version||1;state.expiresAt=expiresAt;
state.diagnostic={server:new URL(host).hostname,stage:"Key ready; waiting for OBS",turnConfigured:(iceServers||config.iceServers||[]).some(i=>[i.urls].flat().some(url=>/^turns?:/i.test(url)))};obsShowDiagnostic(state.diagnostic);
thovidIceServers=iceServers?.length?iceServers:config.iceServers?.length?config.iceServers:THOVID_ICE_SERVERS;
if(ws){
state.ws=ws;
ws.onclose=e=>{
clearInterval(state.ping);
if(state!==obsInput)return;
if(state.ready&&state.pc.connectionState==="connected")return;
obsLost(state,e.reason||"OBS server disconnected. Generate a new key.");
};
ws.onerror=()=>{if(!state.ready)obsLost(state,"OBS server connection failed. Try again.");};
ws.onmessage=e=>{let msg;try{msg=JSON.parse(e.data);}catch{return obsLost(state,"Invalid OBS server response.");}void obsHandleEvent(state,msg);};
state.ping=setInterval(()=>{if(ws.readyState===1)ws.send('{"type":"ping"}');},10000);
}else if(http){state.http=http;void obsPoll(state);}
thovid$("obs-server").value=host+"/live/whip";
thovid$("obs-token").value=key;
thovid$("obs-settings").hidden=false;
obsStatus.textContent="OBS key ready. Paste the private key in OBS under Bearer Token. "+(state.version>=3?"Key valid for up to 24 hours while this tab stays connected.":"Legacy server key valid for up to 15 minutes if the connection stays open.");
}catch(error){
obsLost(state,error.message+" Click Connect to OBS to try the available servers again.");
}
};
window.addEventListener("pagehide",()=>{if(obsInput&&!thovidBroadcastActive)thovidStopMedia();});

let obsVirtualBusy=false;
thovid$("obs-virtual").onclick=async()=>{
if(obsInput||obsVirtualBusy||thovidBroadcastActive||thovidLiveBusy||thovidEnding)return;
obsVirtualBusy=true;
thovidUpdateControls();
try{
const find=async()=>(await navigator.mediaDevices.enumerateDevices()).find(d=>d.kind==="videoinput"&&/obs.*(virtual|camera)/i.test(d.label));
let device=await find();
if(!device){
const permission=await navigator.mediaDevices.getUserMedia({video:true,audio:false});
try{device=await find();}finally{permission.getTracks().forEach(t=>t.stop());}
}
if(!device){obsStatus.textContent="OBS Virtual Camera not found. Start it in OBS and retry.";return;}
const stream=await navigator.mediaDevices.getUserMedia({video:{deviceId:{exact:device.deviceId},width:{ideal:1280},height:{ideal:720},frameRate:{ideal:30}},audio:false});
if(thovidIsViewer||thovidBroadcastActive||thovidLiveBusy||thovidEnding||!thovid$("live-creator-settings").getClientRects().length){stream.getTracks().forEach(t=>t.stop());return;}
thovidCameraSource?.getTracks().forEach(t=>t.stop());
thovidScreenSource?.getTracks().forEach(t=>t.stop());
thovidScreenSource=null;
thovidCameraSource=stream;
thovidWatchCamera(stream);
thovidLiveMode="obs-camera";
thovidRenderPreview();
thovidStatus("OBS Virtual Camera ready. Enable microphone for audio.");
obsStatus.textContent="Check your preview before going live.";
}catch{obsStatus.textContent="Allow camera access and start OBS Virtual Camera, then try again.";}
finally{obsVirtualBusy=false;thovidUpdateControls();}
};

const shareHelp=document.createElement("small");
shareHelp.textContent="To switch between apps, choose Entire Screen. Viewers can see everything on that display. If sharing one window, keep it unminimized.";
shareHelp.style.display="block";
thovid$("live-screen-start").after(shareHelp);
thovid$("live-screen-start").addEventListener("click",thovidEnableScreen);thovid$("live-camera-start").addEventListener("click",thovidEnableCamera);thovid$("live-microphone-start").addEventListener("click",thovidEnableMic);
thovid$("live-desktop-audio-toggle").addEventListener("click",thovidToggleDesktopAudio);
thovid$("live-desktop-volume").addEventListener("input",e=>thovidSetAudioGain("desktop",e.target.value));
thovid$("live-mic-volume").addEventListener("input",e=>thovidSetAudioGain("mic",e.target.value));
thovid$("live-camera-off").addEventListener("click",thovidToggleCamera);thovid$("live-camera-flip").addEventListener("click",thovidFlipCamera);thovid$("live-microphone-off").addEventListener("click",thovidToggleMic);
thovid$("live-stream-btn").addEventListener("click",()=>thovidOpenLive());
thovid$("live-copy-link").addEventListener("click",()=>{const value=thovid$("live-share-link").value;if(!value)return;navigator.clipboard?.writeText(value).then(()=>showMessage("Link copied"),()=>showMessage("Select and copy the link manually."));});
thovid$("live-back").addEventListener("click",()=>{if(thovidBroadcastActive||thovidLiveBusy||thovidEnding||thovidReplayJob)return showMessage("Finish saving the livestream recording before leaving.");thovidClosePeers();thovidCloseSocket();thovidStopChat();if(thovidIsViewer){thovid$("live-viewer-video").srcObject=null;thovidLiveId=null;}else thovidStopMedia();thovidSetSimpleUrl("/",true,{thovidRoute:true,type:"home"});showMainView("app");});
thovid$("live-start-recording").addEventListener("click",async()=>{if(!currentUser||!currentChannelId||!thovidLiveStream||thovidLiveBusy||thovidBroadcastActive||thovidEnding||thovidReplayJob)return;
if(obsInput&&(!obsInput.ready||obsInput.uid!==currentUser.uid||obsInput.channel!==currentChannelId))return showMessage("Reconnect OBS for this channel.");
thovidLiveTitle=thovid$("live-title-input").value.trim().slice(0,100);if(!thovidLiveTitle)return showMessage("Enter a title for your live stream.");thovidLiveDescription=thovid$("live-description-input").value.trim().slice(0,2000);thovidLiveCategory=thovid$("live-category").value||"Entertainment";thovidLiveMadeForKids=thovid$("live-audience").value==="made-for-kids";
thovidReplayEnabled=thovidShouldRecord();
if(thovidReplayEnabled&&(typeof MediaRecorder==="undefined"||(typeof MediaRecorder.isTypeSupported==="function"&&!thovidLiveRecorderCandidates().some(type=>MediaRecorder.isTypeSupported(type)))))return showMessage("This browser cannot record MP4. Use an MP4-capable browser to go live. WebM fallback is disabled.");thovidLiveBusy=true;thovidStatus("Connecting to live server...");thovidUpdateControls();
try{
if(!thovidThumbnail){
// Use the available preview or placeholder even if background painting has stopped.
thovidThumbnail=thovidMakeFallbackLiveThumbnail();
if(thovidThumbnail){const preview=thovid$("live-thumbnail-preview");preview.src=thovidThumbnail;preview.style.display="block";}
}
await thovidConnectPublisher();
if(!thovidLiveStream?.getVideoTracks().some(t=>t.readyState==="live"))throw Error("The OBS or camera source disconnected before going live.");
thovidRecordedChunks=[];thovidChunkUploadQueue=Promise.resolve();thovidChunkIndex=0;thovidChunkUploaded=0;thovidChunkUploadError=null;thovidPendingLiveChunks.clear();thovidRecordingServer=thovidLiveServer;
thovidReplayWatchId="";thovidReplayTried.clear();thovidReplayCooldown.clear();thovidReplayDiskFailed=false;thovidReplayRetryButton.hidden=true;thovidReplayRecoverButton.hidden=true;
if(thovidReplayEnabled){
// Record the same mixed audio track used by the live broadcast.
// This contains microphone + desktop audio after their separate volume controls.
const recordingVideoTracks=thovidLiveStream?.getVideoTracks().filter(track=>track.readyState==="live")||[];
const recordingAudioTracks=thovidLiveStream?.getAudioTracks().filter(track=>track.readyState==="live")||[];
if(!recordingVideoTracks.length)throw new Error("The livestream has no active video track to record.");
if(!recordingAudioTracks.length)console.warn("ThoVid recording: no mixed audio track is available; the recording will be silent.");
const thovidRecordingStream=new MediaStream([thovidRecordingVideo(recordingVideoTracks[0]),...recordingAudioTracks]);
// Require native MP4. Never silently fall back to WebM.
const lowCpu=thovidObsLowCpu();
const recorderOptions={videoBitsPerSecond:lowCpu?1300000:2000000,audioBitsPerSecond:lowCpu?96000:160000};
thovidRecorder=thovidCreateLiveRecorder(thovidRecordingStream,recorderOptions);
thovidReplayJob={uid:currentUser.uid,channelId:currentChannelId,streamId:thovidLiveId,server:thovidRecordingServer,chunkCount:0,thumbnail:thovidThumbnail||"",sourceMode:thovidLiveMode,mimeType:thovidRecorder.mimeType||"",ended:false,startedAt:Date.now()};
void thovidReplayPersist(thovidReplayJob);
thovidRecorder.ondataavailable=e=>{if(e.data?.size){if(thovidReplayJob&&/^video\/(mp4|webm)(?:;|$)/i.test(e.data.type))thovidReplayJob.mimeType=e.data.type;thovidQueueRecordingChunk(e.data);}};
thovidRecorder.onstop=()=>{void thovidSaveRecording();};thovidRecorder.onerror=e=>{thovidChunkUploadError=new Error("The browser recording process failed.");console.error("Live recorder",e);};
thovidRecorder.start(5000);
}
thovidBroadcastActive=true;thovidLiveStartedAt=Date.now();
if(obsInput&&thovidObsLowCpu()){thovid$("obs-hide").checked=true;obsUpdatePreview();}
await set(ref(db,"activeLiveStreams/"+thovidLiveId),{active:true,title:thovidLiveTitle,description:thovidLiveDescription,category:thovidLiveCategory,madeForKids:thovidLiveMadeForKids,thumbnail:thovidThumbnail||"",ownerId:currentUser.uid,channelId:currentChannelId,startedAt:Date.now(),liveServer:thovidLiveServer});
thovid$("live-share-area").style.display="block";thovid$("live-share-link").value=location.origin+"/live="+encodeURIComponent(thovidLiveId);thovid$("live-stop-recording").disabled=false;thovidStartChat(thovidLiveId);thovidStatus("Broadcasting live! Recording segments are being saved; your replay will be published as MP4.",true);
}catch(e){console.error(e);thovidBroadcastActive=false;
if(thovidRecorder){
if(thovidReplayJob&&thovidRecorder.state==="recording"){thovidRecorder.stop();return;}
thovidRecorder.onstop=null;if(thovidRecorder.state==="recording")thovidRecorder.stop();
}
if(thovidReplayJob&&!thovidReplayJob.chunkCount){void thovidReplayForget(thovidReplayJob);thovidReplayJob=null;}
thovidRecorder=null;thovidReleaseBridge();thovidSend({type:"publisher-ended"});thovidCloseSocket();thovidClosePeers();
thovidStatus("Could not go live: "+e.message);showMessage(e.message);
if(thovidLiveId){const failedId=thovidLiveId;remove(ref(db,"activeLiveStreams/"+failedId)).catch(()=>{});void thovidEndServerStream(thovidLiveServer,failedId);thovidLiveId=null;}
}
finally{thovidLiveBusy=false;thovidUpdateControls();}});
async function thovidEndServerStream(server,streamId){
if(!server||!streamId||!currentUser)return;
try{const token=await currentUser.getIdToken();await fetch(server+"/live/end/"+encodeURIComponent(streamId),{method:"POST",headers:{Authorization:"Bearer "+token},signal:AbortSignal.timeout(10000)});}catch(error){console.warn("Live end request:",error.message);}
}
function thovidEndStream(){
if(!thovidBroadcastActive||thovidEnding)return;
thovidEnding=true;thovid$("live-stop-recording").disabled=true;
thovidStatus(thovidReplayEnabled?"Ending live stream, preparing recording…":"Ending livestream…");
if(thovidRecorder?.state==="recording")thovidRecorder.stop();
else void thovidSaveRecording();
}
thovid$("live-stop-recording").addEventListener("click",thovidEndStream);
// A failed final save retains its immutable recording identity and all pending
// blobs. The same job is retried without starting a new stream.
const thovidReplayRetryButton=document.createElement("button");
thovidReplayRetryButton.type="button";thovidReplayRetryButton.textContent="Retry recording save";thovidReplayRetryButton.hidden=true;
thovid$("live-upload-progress").append(thovidReplayRetryButton);
const thovidReplayRecoverButton=document.createElement("button");
thovidReplayRecoverButton.type="button";thovidReplayRecoverButton.textContent="Recover unfinished recording";thovidReplayRecoverButton.hidden=true;
thovid$("live-creator-buttons").append(thovidReplayRecoverButton);
let thovidReplayRecoverable=null;
const thovidReplayQueuePanel=document.createElement("div");
thovidReplayQueuePanel.hidden=true;thovidReplayQueuePanel.style.marginTop="10px";
thovid$("live-upload-progress").after(thovidReplayQueuePanel);
async function thovidRetryBackgroundRecording(item,uid,preferred,button,line){
if(currentUser?.uid!==uid||thovidBroadcastActive||thovidReplayJob)return;
button.disabled=true;button.textContent="Requesting…";
let lastError="No updated recording server responded.";
try{
const token=await currentUser.getIdToken();
for(const host of await thovidReplayQueueHosts(preferred)){
if(currentUser?.uid!==uid)throw Error("Sign in to the recording account.");
try{
const response=await fetch(host+"/live/recording/retry/"+encodeURIComponent(item.streamId),{method:"POST",headers:{Authorization:"Bearer "+token},cache:"no-store",signal:AbortSignal.timeout(15000)});
const data=await response.json().catch(()=>({}));
if(response.ok&&data.success){
line.textContent=(item.title||"Live stream")+" — "+thovidReplayStatusLabel(data);
await thovidReplayRefreshRecovery();
return;
}
lastError=data.error||"Server returned HTTP "+response.status;
if([403,409].includes(response.status)&&data.error)break;
}catch(error){lastError=error.message;}
}
showMessage(lastError);
}catch(error){showMessage(error.message);}
finally{button.disabled=false;button.textContent="Retry MP4";}
}
async function thovidReplayRefreshBackground(uid,rows){
if(thovidReplayJob||thovidBroadcastActive||currentUser?.uid!==uid)return;
let watches=[...rows.entries()].filter(([key,v])=>key.endsWith(":watch")&&v?.uid===uid).map(([,v])=>v).sort((a,b)=>b.acceptedAt-a.acceptedAt);
const hosts=await thovidReplayQueueHosts(watches[0]?.server||thovidLiveServer);
for(const host of hosts){
try{
if(currentUser?.uid!==uid||thovidReplayJob||thovidBroadcastActive)return;
const token=await currentUser.getIdToken();
const response=await fetch(host+"/live/recording/jobs",{headers:{Authorization:"Bearer "+token},cache:"no-store",signal:AbortSignal.timeout(12000)});
if(!response.ok)continue;
const data=await response.json();
if(!data.success||!Array.isArray(data.jobs))continue;
if(currentUser?.uid!==uid||thovidReplayJob||thovidBroadcastActive)return;
thovidReplayQueuePanel.replaceChildren();
const title=document.createElement("strong");title.textContent="Background recordings";thovidReplayQueuePanel.append(title);
for(const item of data.jobs.slice(0,10)){
const line=document.createElement("div");line.textContent=(item.title||"Live stream")+" — "+thovidReplayStatusLabel(item);
if(Number(item.chunkExpected)>0&&["queued","failed","needs-attention","retry-wait","waiting-for-chunks","finalizing","processing","awaiting-final-count"].includes(item.status)){
const retry=document.createElement("button");retry.type="button";retry.textContent="Retry MP4";retry.style.marginLeft="8px";retry.onclick=()=>void thovidRetryBackgroundRecording(item,uid,host,retry,line);line.append(retry);
}
if(item.status==="complete"&&item.videoId){const link=document.createElement("a");link.href="/video="+encodeURIComponent(item.videoId);link.textContent=" Watch";line.append(link);}
thovidReplayQueuePanel.append(line);
}
thovidReplayQueuePanel.hidden=!data.jobs.length;
const unfinished=data.jobs.find(job=>thovidReplayFinalStates.has(job.status)&&job.status!=="complete");
if(unfinished&&!watches.some(job=>job.streamId===unfinished.streamId)){
watches.unshift({uid,streamId:unfinished.streamId,chunkCount:unfinished.chunkExpected,server:host,acceptedAt:unfinished.endedAt});
}
break;
}catch(error){console.warn("Replay queue status unavailable:",host,error.message);}
}
if(currentUser?.uid!==uid||thovidReplayJob||thovidBroadcastActive||!watches.length)return;
const job=watches[0];
thovid$("live-upload-progress").style.display="block";
thovid$("live-upload-progress-bar").style.width="35%";
thovid$("live-upload-text").textContent="Checking background conversion. You can close this page.";
if(thovidReplayWatchId!==job.streamId)void thovidWatchLiveFinalization(job,job.server);
}
async function thovidReplayRefreshRecovery(){
if(thovidReplayJob){thovidReplayRecoverButton.hidden=true;return;}
const uid=currentUser?.uid;if(!uid)return;
try{
const rows=await thovidReplayRead(uid);
if(currentUser?.uid!==uid||thovidReplayJob||thovidBroadcastActive)return;
const jobs=[...rows.entries()].filter(([key,value])=>key.endsWith(":meta")&&value?.uid===uid&&value.chunkCount>0).map(([,v])=>v).sort((a,b)=>b.startedAt-a.startedAt);
thovidReplayRecoverable=jobs[0]||null;thovidReplayRecoverButton.hidden=!thovidReplayRecoverable;
if(!thovidReplayRecoverable)void thovidReplayRefreshBackground(uid,rows);
}catch(error){console.warn("Could not check local replay recovery:",error.message);void thovidReplayRefreshBackground(uid,new Map());}
}
thovidReplayRecoverButton.onclick=async()=>{
const job=thovidReplayRecoverable;
if(!job||thovidReplayJob||thovidLiveBusy||thovidBroadcastActive||currentUser?.uid!==job.uid)return;
if(!job.ended&&!confirm("Recover only if this livestream has stopped in every tab. This will save the captured recording. Continue?"))return;
thovidLiveBusy=true;thovidReplayRecoverButton.disabled=true;
try{
const rows=await thovidReplayRead(job.uid);
if(currentUser?.uid!==job.uid)throw Error("Sign in to the original account.");
const fresh=rows.get(thovidReplayKey(job)+"meta");
if(!fresh||fresh.chunkCount<1)throw Error("No unfinished recording is available.");
thovidReplayJob={...fresh,ended:true};thovidRecordingServer=fresh.server;thovidChunkIndex=fresh.chunkCount;
thovidPendingLiveChunks.clear();thovidReplayTried.clear();thovidReplayCooldown.clear();thovidChunkUploadQueue=Promise.resolve();thovidReplayWatchId="";
const prefix=thovidReplayKey(fresh)+"chunk:";
for(const [key,blob] of rows){if(key.startsWith(prefix)&&blob?.size){const index=Number(key.slice(prefix.length));if(Number.isSafeInteger(index)&&index>=0&&index<fresh.chunkCount){thovidPendingLiveChunks.set(index,blob);thovidReplayTried.add(index);}}}
thovidChunkUploaded=Math.max(0,fresh.chunkCount-thovidPendingLiveChunks.size);thovidReplayRecoverButton.hidden=true;
await thovidReplayPersist(thovidReplayJob);
thovidLiveBusy=false;
void thovidFinishReplay();
}catch(error){thovidLiveBusy=false;showMessage(error.message);}
finally{thovidReplayRecoverButton.disabled=false;thovidUpdateControls();}
};
thovidReplayRetryButton.onclick=()=>{if(thovidReplayJob?.ended&&!thovidLiveBusy)void thovidFinishReplay();};
window.addEventListener("beforeunload",event=>{if(thovidReplayJob){event.preventDefault();event.returnValue="";}});
async function thovidFinishReplay(){
const job=thovidReplayJob;if(!job?.ended||thovidLiveBusy)return;
clearTimeout(thovidReplayRetryTimer);thovidReplayRetryTimer=0;
thovidLiveBusy=true;thovidEnding=true;thovidReplayRetryButton.hidden=true;thovidUpdateControls();
thovid$("live-upload-progress").style.display="block";thovid$("live-upload-progress-bar").style.width="15%";
thovid$("live-upload-text").textContent="Saving remaining recording segments through available servers...";
try{
await thovidReplayToken(job);
void thovidDeclareReplay(job).catch(error=>console.warn("Recording folder declaration:",error.message));
await thovidFlushLiveChunks(job.streamId,job.server);
const server=await thovidFinalizeReplay(job);
await thovidReplayAccepted(job,server);thovidReplayJob=null;thovidLiveId=null;thovidRecordingServer="";
thovid$("live-upload-progress-bar").style.width="35%";
thovid$("live-upload-text").textContent="All "+job.chunkCount+" segments saved. "+thovidReplayServerName(server)+" accepted MP4 processing in the background. You can close this page.";
thovidStatus("Stream ended. Recording saved; Render is finishing the MP4.");
void thovidWatchLiveFinalization(job,server);
}catch(error){
console.error("ThoVid live recording save failed:",error);
thovid$("live-upload-text").textContent="Recording not finalized. "+thovidPendingLiveChunks.size+" segment(s) remain queued. "+error.message+(thovidReplayDiskFailed?" Keep this tab open: local recovery is unavailable.":"");
thovidStatus("Recording needs another attempt. Retry now or wait for automatic retry.");
thovidReplayRetryButton.hidden=false;
if(currentUser?.uid===job.uid)thovidReplayRetryTimer=setTimeout(()=>{if(thovidReplayJob===job&&!thovidLiveBusy)void thovidFinishReplay();},30000);
}finally{thovidLiveBusy=false;thovidEnding=false;thovidUpdateControls();}
}
async function thovidSaveRecording(){
const streamId=thovidLiveId,server=thovidLiveServer,job=thovidReplayJob;
thovidBroadcastActive=false;thovidEnding=true;thovidLiveBusy=true;
thovidRecorder=null;
thovidReleaseBridge();
thovidSend({type:"publisher-ended"});thovidClosePeers();thovidCloseSocket();thovidStopChat();
if(streamId)await update(ref(db,"activeLiveStreams/"+streamId),{active:false,endedAt:Date.now()}).catch(e=>console.warn("Live metadata",e));
thovid$("live-stop-recording").disabled=true;thovidStopMedia();
void thovidEndServerStream(server,streamId);
if(!job||!job.chunkCount){
if(job)await thovidReplayForget(job);
thovidReplayJob=null;thovidStatus("Stream ended, but no recording segments were captured.");
thovidLiveId=null;thovidRecordingServer="";thovidLiveBusy=false;thovidEnding=false;thovidUpdateControls();return;
}
job.ended=true;job.server=thovidRecordingServer||job.server;
await thovidReplayPersist(job);thovidLiveBusy=false;
await thovidFinishReplay();
}

thovidDirectory();
const thovidIncomingLive=new URLSearchParams(location.search).get("live");if(thovidIncomingLive){let attempts=0;const timer=setInterval(()=>{if(currentUser){clearInterval(timer);thovidOpenLive(thovidIncomingLive);}else if(++attempts>60)clearInterval(timer);},500);}



const THOVID_AI_MOD_SERVER = 'https://thomoderationai.onrender.com';
let thovidAiMonitorUnsubscribe = null;
let thovidAiVideoUnsubscribe = null;
let thovidAiHealthSerial = 0;
function thovidAiWakeAfterUpload(){
// GET wakes Render even if the browser does not need to read the response.
// No secret API key is exposed in client HTML.
fetch(THOVID_AI_MOD_SERVER+'/health', {method:'GET',mode:'no-cors',keepalive:true})
.catch(err=>console.warn('AI wake request could not be completed:',err));
}
function thovidAiEl(id){return document.getElementById(id)}
function thovidAiDrawScanList(statuses,videos){
const results=thovidAiEl('ai-moderation-progress');if(!results)return;
// Only actual AI-flagged statuses appear as rows. Good videos and failures stay hidden here.
const entries=Object.entries(statuses||{})
.filter(([id,s])=>s?.flagged===true && videos?.[id] && !videos[id].banned && !videos[id].terminated)
.sort((a,b)=>(b[1]?.checkedAt||0)-(a[1]?.checkedAt||0))
.slice(0,10);
results.replaceChildren();
if(!entries.length){results.textContent='No flagged videos.';return;}
for(const [id,s] of entries){
const row=document.createElement('div');row.className='ai-report';
const title=document.createElement('strong');title.textContent=String(videos[id]?.title||'Video');
const by=document.createElement('div');by.className='ai-scan-meta';by.textContent='Reported by: AI';
row.append(title,by);results.append(row);
}
}
let thovidAiVideoCache={},thovidAiStatusCache={};
function thovidAiRefresh(){
const v=thovidAiVideoCache,s=thovidAiStatusCache;
const keys=Object.keys(v).filter(id=>v[id]&&v[id].videoUrl&&!v[id].banned&&!v[id].terminated);
const done=keys.filter(id=>['complete','partial'].includes(s[id]?.state)).length;
const active=keys.filter(id=>!s[id]||['queued','scanning','waiting'].includes(s[id]?.state)).length;
const failed=keys.filter(id=>s[id]?.state==='error').length;
const flags=keys.filter(id=>s[id]?.flagged===true).length;
for(const [k,val] of [['ai-done',done],['ai-waiting',active],['ai-failed',failed],['ai-flags',flags]]){const el=thovidAiEl(k);if(el)el.textContent=String(val)}
thovidAiDrawScanList(s,v);
}
async function thovidAiHealthCheck(){
const status=thovidAiEl('ai-moderation-connection');if(!status)return;
const serial=++thovidAiHealthSerial;
status.textContent='Contacting Render automatically…';
try{
const response=await fetch(THOVID_AI_MOD_SERVER+'/health',{signal:AbortSignal.timeout(115000)});
if(!response.ok)throw Error('HTTP '+response.status);
const info=await response.json();
if(serial!==thovidAiHealthSerial)return;
status.textContent='Render connected · Google Gemini: '+(info.model||'configured')+' · Server queue: '+(info.queued??'?')+(info.processing?' · Scanning now':' · Ready')+' · Automatic mode: '+(info.autoScan?'ON':'OFF');
}catch(e){if(serial===thovidAiHealthSerial)status.textContent='Unable to confirm AI server right now: '+e.message+' (uploads still wake it automatically).'}
}
function thovidAiStartMonitor(){
if(thovidAiMonitorUnsubscribe||!isModerator)return;
thovidAiHealthCheck();
thovidAiMonitorUnsubscribe=onValue(ref(db,'aiScanStatus'),snap=>{thovidAiStatusCache=snap.val()||{};thovidAiRefresh()},e=>{const el=thovidAiEl('ai-moderation-progress');if(el)el.textContent='Cannot read AI status: '+e.message});
thovidAiVideoUnsubscribe=onValue(ref(db,'videos'),snap=>{thovidAiVideoCache=snap.val()||{};thovidAiRefresh()},e=>console.warn('AI videos monitor:',e));
}
const thovidAiModerationButton=thovidAiEl('moderation-btn');
if(thovidAiModerationButton){
const oldHandler=thovidAiModerationButton.onclick;
thovidAiModerationButton.onclick=async function(...args){
if(oldHandler)await oldHandler.apply(this,args);
if(isModerator)thovidAiStartMonitor();
};
}
// ===== Moderator-only AI diagnostics (never puts API keys in HTML) =====
async function thovidAiRunDiagnostics(){
const button=thovidAiEl('ai-run-diagnostics');
const hint=thovidAiEl('ai-diagnostics-hint');
const box=thovidAiEl('ai-diagnostics-results');
if(!button||!hint||!box||!isModerator||!currentUser)return;
button.disabled=true;hint.textContent='Testing Gemini and Firebase…';box.hidden=true;
try{
const token=await currentUser.getIdToken();
const response=await fetch(THOVID_AI_MOD_SERVER+'/diagnostics',{
method:'GET',headers:{Authorization:'Bearer '+token},
signal:AbortSignal.timeout(115000),cache:'no-store'
});
const report=await response.json().catch(()=>({error:'The Render server did not return JSON.'}));
if(!response.ok)throw Error(report.error||'Server HTTP '+response.status);
const checks=report.checks||{};
const list=[
'Server: '+(checks.server?.ok?'OK':'FAILED'),
'Firebase: '+(checks.firebase?.ok?'OK':'FAILED')+(checks.firebase?.message?' — '+checks.firebase.message:''),
'Google API key / model list: '+(checks.models?.ok?'OK':'FAILED')+(checks.models?.message?' — '+checks.models.message:''),
'Selected Gemini model ('+(report.model||'unknown')+'): '+(checks.modelAvailable?.ok?'AVAILABLE':'NOT VERIFIED')+(checks.modelAvailable?.message?' — '+checks.modelAvailable.message:''),
'Gemini test request: '+(checks.gemini?.ok?'OK':'FAILED')+(checks.gemini?.message?' — '+checks.gemini.message:''),
'Recent failed scans: '+(report.recentFailures?.count??'unknown')
];
for(const issue of (report.recentFailures?.examples||[]))list.push('• '+issue.type+': '+issue.count+' occurrence(s)'+(issue.httpStatus?' (HTTP '+issue.httpStatus+')':''));
box.textContent=list.join('\n');box.hidden=false;
hint.textContent=report.ok?'Diagnostics complete':'Issues found — see results below';
}catch(e){hint.textContent='Diagnostics could not finish';box.textContent='Connection / permissions: '+e.message+'\nMake sure the UPDATED server.js is deployed on Render and your account is a moderator.';box.hidden=false;}
finally{button.disabled=false;}
}
thovidAiEl('ai-run-diagnostics')?.addEventListener('click',thovidAiRunDiagnostics);
// Moderator-initiated recheck of every existing eligible video (no video selection).
async function thovidAiRunAgain(){
const button=thovidAiEl('ai-run-again'), hint=thovidAiEl('ai-rerun-hint');
if(!button||!hint||!isModerator||!currentUser)return;
if(!await askSiteConfirmation('Run AI Moderation Again','Run AI moderation again on all existing videos? This uses your Google Gemini API quota.','Run Again'))return;
button.disabled=true;hint.textContent='Contacting Render and preparing full rescan…';
try{
const token=await currentUser.getIdToken();
const response=await fetch(THOVID_AI_MOD_SERVER+'/rescan-all',{
method:'POST',headers:{Authorization:'Bearer '+token},
signal:AbortSignal.timeout(115000),cache:'no-store'
});
const result=await response.json().catch(()=>({error:'The server did not return JSON.'}));
if(!response.ok)throw Error(result.error||'Server HTTP '+response.status);
const count=Number(result.added||0),already=Number(result.alreadyQueued||0);
hint.textContent=count+' video(s) queued for recheck'+(already?' · '+already+' already scanning/queued':'')+(result.truncated?' · Some videos deferred due to batch limit':'')+'.';
thovidAiHealthCheck();
}catch(e){
hint.textContent='Could not restart scans: '+e.message+'. Make sure the updated server.js is deployed.';
}finally{button.disabled=false;}
}
thovidAiEl('ai-run-again')?.addEventListener('click',thovidAiRunAgain);


/* ThoVid feature completion pack */
(function(){
"use strict";
const E=id=>document.getElementById(id);
const store={get(k){try{return JSON.parse(localStorage.getItem(k)||"{}")}catch{return{}}},set(k,v){try{localStorage.setItem(k,JSON.stringify(v))}catch(e){console.warn(e)}}};
const watchKey=()=>"thovid_continue_"+(currentUser?.uid||"guest");
function addContinueSection(){const host=E("thovid-continue-watching")||document.createElement("section");host.id="thovid-continue-watching";host.hidden=true;const main=document.querySelector(".home-main-column");const anchor=E("recommended-heading")||E("recommendations");if(main&&anchor&&anchor.parentNode===main){if(host.parentNode!==main||host.nextElementSibling!==anchor)main.insertBefore(host,anchor)}else if(main&&!host.parentNode)main.prepend(host)}
function paintContinue(){const host=E("thovid-continue-watching");if(!host)return;const rows=Object.entries(store.get(watchKey())).filter(([,v])=>v&&(!Number(tvRead("expiry",0))||v.updatedAt>Date.now()-Number(tvRead("expiry",0))*86400000)&&v.time>5&&v.duration>0&&v.time<v.duration-15).sort((a,b)=>b[1].updatedAt-a[1].updatedAt).slice(0,8);host.replaceChildren();host.hidden=!rows.length;if(!rows.length)return;const h=document.createElement("h2");h.textContent="Continue Watching";host.append(h);const grid=document.createElement("div");grid.className="thovid-continue-grid";rows.forEach(([id,v])=>{const b=document.createElement("button");b.className="thovid-continue-card";const img=document.createElement("img");img.src=v.thumbnail||"";img.alt="";const title=document.createElement("strong");title.textContent=v.title||"Continue video";const track=document.createElement("div");track.className="thovid-continue-track";const fill=document.createElement("span");fill.style.width=Math.min(100,v.time/v.duration*100)+"%";track.append(fill);b.append(img,title,track);b.onclick=async()=>{const snap=await get(ref(db,"videos/"+id));if(snap.exists())openVideo(snap.val(),id,true)};grid.append(b)});host.append(grid)}
const oldHome=showHomeTab;showHomeTab=function(...a){const r=oldHome.apply(this,a);addContinueSection();paintContinue();return r};
const oldOpen=openVideo;openVideo=async function(v,id,...a){const r=await oldOpen.call(this,v,id,...a);const p=E("video-player");if(p&&id&&!p.dataset.thovidContinue){p.dataset.thovidContinue="1";let last=0;const save=()=>{if(Date.now()-last<3500||tvRead("paused",false))return;const duration=Number.isFinite(p.duration)?p.duration:Number(v?.duration||0);if((!p.tvLow?.()&&!(duration>0))||Date.now()-last<3500)return;last=Date.now();const d=store.get(watchKey());d[id]={time:p.currentTime,duration,title:v?.title||"Video",thumbnail:v?.thumbnail||"",updatedAt:Date.now()};store.set(watchKey(),d)};p.addEventListener("timeupdate",save);p.addEventListener("pause",save);p.addEventListener("ended",()=>{const d=store.get(watchKey());delete d[id];store.set(watchKey(),d);paintContinue()});const saved=store.get(watchKey())[id];if(saved&&saved.time>5&&!p.closest(".tv-short")){const resume=()=>{if(!p.tvLow?.()&&Number.isFinite(p.duration)&&p.currentTime<1)p.currentTime=Math.min(saved.time,p.duration-2)};if(p.readyState>=1)resume();else p.addEventListener("loadedmetadata",resume,{once:true})}}return r};
function searchSuggest(){const input=E("search-box");if(!input||input.dataset.thovidSuggest)return;input.dataset.thovidSuggest="1";const dl=document.createElement("datalist");dl.id="thovid-suggestions";input.setAttribute("list",dl.id);input.parentNode.append(dl);let timer;input.addEventListener("input",()=>{clearTimeout(timer);const q=input.value.trim().toLowerCase();if(q.length<2){dl.replaceChildren();return}timer=setTimeout(async()=>{try{const mode=E("search-mode")?.value||"videos";const values=Object.values(mode==="channels"?(await tvChannels()).val()||{}:tvCards).filter(Boolean).map(x=>String(mode==="channels"?(x.name||x.username||""):(x.title||""))).filter(x=>x.toLowerCase().includes(q)).slice(0,8);dl.replaceChildren();values.forEach(v=>{const o=document.createElement("option");o.value=v;dl.append(o)})}catch(e){console.warn("Suggestions:",e)}},250)})}
searchSuggest();
/* Collapse replies and add per-comment like/dislike controls. */
const oldComment=createComment;createComment=function(c,id,videoId){const node=oldComment(c,id,videoId),replies=node.querySelector(".reply-list");if(replies&&replies.children.length){const n=replies.children.length,b=document.createElement("button");b.textContent="Show "+n+" repl"+(n===1?"y":"ies");replies.hidden=true;b.onclick=()=>{replies.hidden=!replies.hidden;b.textContent=(replies.hidden?"Show ":"Hide ")+n+" repl"+(n===1?"y":"ies")};node.querySelector(".comment-buttons")?.prepend(b)}
const bar=document.createElement("div");bar.className="thovid-comment-reactions";for(const kind of ["likes","dislikes"]){const b=document.createElement("button");b.textContent=(kind==="likes"?"Like ":"Dislike ")+Number(c[kind]||0);b.onclick=async()=>{if(!currentUser)return showMessage("Log in to react.");try{await runTransaction(ref(db,"videoComments/"+videoId+"/"+id),v=>{if(!v)return v;v.likesBy=v.likesBy||{};v.dislikesBy=v.dislikesBy||{};v.likes=Number(v.likes||0);v.dislikes=Number(v.dislikes||0);const other=kind==="likes"?"dislikes":"likes",uid=currentUser.uid;if(v[kind+"By"][uid]){delete v[kind+"By"][uid];v[kind]=Math.max(0,v[kind]-1)}else{if(v[other+"By"][uid]){delete v[other+"By"][uid];v[other]=Math.max(0,v[other]-1)}v[kind+"By"][uid]=true;v[kind]++}return v})}catch(e){showMessage("Could not react: "+e.message)}};bar.append(b)}node.querySelector(".comment-buttons")?.append(bar);return node};

/* Crop selected thumbnail image to 16:9 in the existing edit dialog. */
const oldEdit=openEditModal;openEditModal=function(...a){const r=oldEdit.apply(this,a);const box=E("site-box-container")?.querySelector(".site-box");if(!box||box.querySelector(".thovid-crop-input"))return r;const thumb=box.querySelectorAll('input:not([type="checkbox"])')[1];if(!thumb)return r;const f=document.createElement("input");f.type="file";f.accept="image/*";f.className="thovid-crop-input";f.style.display="block";const label=document.createElement("label");label.textContent="Choose thumbnail image (center-cropped to 16:9)";label.append(f);thumb.insertAdjacentElement("afterend",label);f.onchange=()=>{const file=f.files?.[0];if(!file)return;if(!file.type.startsWith("image/")||file.size>12*1024*1024)return showMessage("Choose an image under 12 MB.");const reader=new FileReader();reader.onload=()=>{const img=new Image();img.onload=()=>{const w=Math.min(img.width,img.height*16/9),h=w*9/16,x=(img.width-w)/2,y=(img.height-h)/2,c=document.createElement("canvas");c.width=640;c.height=360;c.getContext("2d").drawImage(img,x,y,w,h,0,0,640,360);thumb.value=c.toDataURL("image/jpeg",.82)};img.src=reader.result};reader.readAsDataURL(file)};return r};
/* Channel banner is rendered by the existing #channel-banner element in openChannel. Do not create a second banner. */
/* Compress uploaded banners before storing them in Realtime Database. */
const bannerFile=E("studio-profile-banner-file"),bannerField=E("studio-profile-banner"),bannerPreview=E("studio-profile-banner-preview"),bannerPreviewImage=E("studio-profile-banner-preview-image");
if(bannerFile&&!bannerFile.dataset.thovidBound){bannerFile.dataset.thovidBound="1";bannerFile.addEventListener("change",()=>{const file=bannerFile.files?.[0];if(!file)return;if(!file.type.startsWith("image/")){showMessage("Choose an image file for your banner.");bannerFile.value="";return}if(file.size>12*1024*1024){showMessage("Banner image must be 12 MB or smaller.");bannerFile.value="";return}const reader=new FileReader();reader.onerror=()=>showMessage("Could not read that banner image.");reader.onload=()=>{const image=new Image();image.onerror=()=>showMessage("That banner image could not be opened.");image.onload=()=>{const maxW=1600,maxH=450,scale=Math.min(1,maxW/image.width,maxH/image.height),w=Math.max(1,Math.round(image.width*scale)),h=Math.max(1,Math.round(image.height*scale)),canvas=document.createElement("canvas");canvas.width=w;canvas.height=h;const ctx=canvas.getContext("2d");if(!ctx){showMessage("Your browser could not process the banner image.");return}ctx.drawImage(image,0,0,w,h);const data=canvas.toDataURL("image/jpeg",.78);if(data.length>850000){showMessage("This banner is still too large. Choose a smaller image.");return}bannerField.value=data;if(bannerPreviewImage)bannerPreviewImage.src=data;if(bannerPreview)bannerPreview.style.display="block"};image.src=String(reader.result)};reader.readAsDataURL(file)})}
if(bannerField&&!bannerField.dataset.thovidPreviewBound){bannerField.dataset.thovidPreviewBound="1";bannerField.addEventListener("input",()=>{const value=bannerField.value.trim();if(value&&bannerPreviewImage){bannerPreviewImage.src=value;if(bannerPreview)bannerPreview.style.display="block"}else if(bannerPreview)bannerPreview.style.display="none"})}
if(bannerField?.value&&bannerPreviewImage){bannerPreviewImage.src=bannerField.value;if(bannerPreview)bannerPreview.style.display="block"}
/* Studio quick actions, preserving all existing tabs and pages. */
const oldDash=openDashboard;openDashboard=async function(...a){const r=await oldDash.apply(this,a);const tabs=document.querySelector("#dashboard-view .studio-tabs");if(tabs&&!E("thovid-studio-quick")){const box=document.createElement("div");box.id="thovid-studio-quick";box.className="studio-section";const h=document.createElement("h2");h.textContent="Quick actions";box.append(h);[["Upload video",()=>E("upload-video-btn")?.click()],["Video editor",()=>openStudioPage("editor")],["Your videos",()=>openStudioPage("videos")],["Playlists",()=>openStudioPage("playlists")],["Channel profile",()=>openStudioPage("profile")]].forEach(([t,fn])=>{const b=document.createElement("button");b.textContent=t;b.onclick=fn;box.append(b)});E("studio-overview").prepend(box)}return r};
/* Local Continue Watching history control in Settings. */
const oldSettings=openSettings;openSettings=async function(...a){const r=await oldSettings.apply(this,a);const view=E("settings-view");if(view&&!E("thovid-history-setting")){const d=document.createElement("details");d.id="thovid-history-setting";d.className="settings-group";const sm=document.createElement("summary");sm.textContent="Viewing history";const p=document.createElement("p");p.textContent="Continue Watching is saved only in this browser.";const b=document.createElement("button");b.textContent="Clear Continue Watching history";b.onclick=()=>{store.set(watchKey(),{});paintContinue();showMessage("Viewing history cleared.")};d.append(sm,p,b);view.append(d)}return r};
function sanitizeWhatsNewHtml(input){
const parser=new DOMParser();
const doc=parser.parseFromString(String(input||""),"text/html");
const allowed=new Set(["P","BR","STRONG","B","EM","I","U","H1","H2","H3","UL","OL","LI","A","BLOCKQUOTE","DIV"]);
function clean(node){
[...node.childNodes].forEach(child=>{
if(child.nodeType===Node.ELEMENT_NODE){
if(!allowed.has(child.tagName)){
clean(child);
child.replaceWith(...child.childNodes);
return;
}
const originalHref=child.tagName==="A"?child.getAttribute("href"):null;
[...child.attributes].forEach(attr=>child.removeAttribute(attr.name));
if(child.tagName==="A"){
const href=originalHref;
if(href){try{const url=new URL(href,location.origin);if(url.protocol==="https:"||url.protocol==="http:"){child.setAttribute("href",url.href);child.setAttribute("target","_blank");child.setAttribute("rel","noopener noreferrer")}}catch{}}
}
clean(child);
}else if(child.nodeType!==Node.TEXT_NODE){child.remove();}
});
}
clean(doc.body);
return doc.body.innerHTML;
}
async function loadWhatsNewWiki(){
const editor=document.getElementById("whats-new-wiki-editor"),area=document.getElementById("whats-new-wiki-text"),content=document.getElementById("whats-new-wiki-content"),empty=document.getElementById("whats-new-wiki-empty"),save=document.getElementById("whats-new-wiki-save"),toolbar=document.getElementById("whats-new-toolbar");
if(!editor||!area||!content||!empty||!save)return;
const isAdmin=()=>!!currentUser&&String(currentUser.email||"").toLowerCase()===String(ADMIN_EMAIL||"").toLowerCase();
editor.style.display=isAdmin()?"block":"none";
try{
const snap=await get(ref(db,"siteContent/whatsNewWiki"));
const stored=snap.exists()?snap.val():null;
const value=typeof stored==="string"?stored:String(stored?.text||"");
const html=/<\/?(p|br|strong|b|em|i|u|h[1-3]|ul|ol|li|a|blockquote|div)\b/i.test(value)?sanitizeWhatsNewHtml(value):(value.trim()?"<p>"+value.replace(/[&<>"]/g,ch=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[ch])).replace(/\n/g,"<br>")+"</p>":"");
content.innerHTML=html;
area.innerHTML=html;
empty.style.display=html.trim()?"none":"block";
}catch(error){
content.replaceChildren();area.replaceChildren();empty.textContent="What's New could not be loaded. Please try again.";empty.style.display="block";
console.warn("ThoVid What's New:",error);
}
if(toolbar&&!toolbar.dataset.bound){
toolbar.dataset.bound="1";
toolbar.addEventListener("mousedown",e=>{if(e.target.closest("button"))e.preventDefault()});
toolbar.addEventListener("click",e=>{
const button=e.target.closest("[data-wnew-command]");
if(!button||!isAdmin())return;
area.focus();
const command=button.dataset.wnewCommand,value=button.dataset.wnewValue||null;
try{document.execCommand(command,false,value)}catch(error){console.warn("What's New formatting:",error)}
});
}
const linkButton=document.getElementById("whats-new-add-link");
if(linkButton&&!linkButton.dataset.bound){
linkButton.dataset.bound="1";
linkButton.addEventListener("mousedown",e=>e.preventDefault());
linkButton.addEventListener("click",()=>{
if(!isAdmin())return;
const selection=window.getSelection(),savedRange=selection&&selection.rangeCount?selection.getRangeAt(0).cloneRange():null;
const raw=prompt("Enter the full link URL (https:// or http://):");
if(!raw)return;
let url;try{url=new URL(raw.trim())}catch{return showMessage("Enter a valid full URL.")};
if(!["https:","http:"].includes(url.protocol))return showMessage("Only http:// and https:// links are allowed.");
area.focus();
if(savedRange){selection.removeAllRanges();selection.addRange(savedRange)}
if(selection&&selection.toString().trim())document.execCommand("createLink",false,url.href);
else{const label=prompt("What text should the link show?")||url.hostname;document.execCommand("insertHTML",false,'<a href="'+url.href.replace(/&/g,"&amp;").replace(/"/g,"&quot;")+'" target="_blank" rel="noopener noreferrer">'+label.replace(/[&<>"]/g,ch=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[ch]))+'</a>')}
area.focus();
});
}
save.onclick=async()=>{
if(!isAdmin())return showMessage("Only the ThoVid administrator can publish What's New.");
save.disabled=true;
try{
const value=sanitizeWhatsNewHtml(area.innerHTML);
await set(ref(db,"siteContent/whatsNewWiki"),{text:value,updatedAt:Date.now(),updatedBy:currentUser.uid});
content.innerHTML=value;empty.style.display=value.trim()?"none":"block";
document.getElementById("whats-new-wiki-status").textContent=" Published.";
showMessage("What's New has been published.");
}catch(error){
document.getElementById("whats-new-wiki-status").textContent=" Could not publish: "+error.message;
showMessage("Could not publish What's New: "+error.message);
}finally{save.disabled=false;}
};
}
window.tvLoadWiki=loadWhatsNewWiki;
addContinueSection();paintContinue();searchSuggest();
})();


/* Branded not-found screen for unknown GitHub Pages paths; known SPA routes still work. */
(function(){
const previousOpenRoute=thovidOpenIncomingRoute;
thovidOpenIncomingRoute=async function(){
const requested=new URLSearchParams(location.search).get("route");
const route=thovidReadIncomingRoute();
if(requested&&!route){
["auth","app","channel-view","video-view","dashboard-view","settings-view","playlist-view","forums-view","whats-new-view","subscriptions-view","history-view"].forEach(id=>{const el=document.getElementById(id);if(el)el.style.display="none"});
document.getElementById("search-area")?.style.setProperty("display","none");
let page=document.getElementById("thovid-not-found");
if(!page){page=document.createElement("section");page.id="thovid-not-found";page.style.cssText="position:fixed;inset:0;z-index:70000;background:#fafafa;display:grid;place-items:center;padding:16px;color:#111";const card=document.createElement("div");card.style.cssText="width:min(600px,100%);padding:28px;border:1px solid #ddd;background:#fff;text-align:center";const code=document.createElement("h1");code.textContent="404";code.style.fontSize="64px";const title=document.createElement("h2");title.textContent="We couldn't find that ThoVid page.";const message=document.createElement("p");message.textContent="The link may be incorrect, or the page may have moved.";const back=document.createElement("button");back.textContent="Back to ThoVid";back.className="site-box-primary";back.onclick=()=>{history.replaceState({thovidRoute:true,type:"home"},"","/");page.remove();if(currentUser)showApp();else showAuth();showHomeTab()};card.append(code,title,message,back);page.append(card);document.body.append(page)}
page.style.display="grid";return;
}
return previousOpenRoute.apply(this,arguments);
};
})();


/* THOVID_FOLLOWERS_ONLY_V2 */
(function(){
"use strict";
const style=document.createElement("style");
style.textContent='.thovid-analytics-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin-top:10px}.thovid-analytics-card{border:1px solid #ddd;background:#fff;padding:12px;min-width:0}.thovid-analytics-card small{display:block;color:#666}.thovid-analytics-card strong{display:block;font-size:22px;margin-top:5px;overflow-wrap:anywhere}body.dark-mode .thovid-analytics-card{background:#202124;color:#eee;border-color:#444}body.dark-mode .thovid-analytics-card small{color:#bbb}@media(max-width:650px){.thovid-analytics-grid{grid-template-columns:repeat(2,minmax(0,1fr))}.thovid-analytics-card strong{font-size:19px}}';
document.head.appendChild(style);
const countFormat=n=>(Number(n)||0).toLocaleString();
async function toggleFollow(id,button,bell){
if(!currentUser)return showMessage("Log in to follow channels.");
if(currentChannelId===id){button.textContent="Your channel";if(bell)bell.style.display="none";return showMessage("You cannot follow your own channel.")}
try{const ownerSnap=await get(ref(db,"channels/"+id+"/ownerId"));if(ownerSnap.val()===currentUser.uid){button.textContent="Your channel";if(bell)bell.style.display="none";return showMessage("You cannot follow your own channel.")}}catch(e){console.warn("Could not verify channel ownership:",e);return showMessage("Could not verify channel ownership. Please try again.")}
const r=ref(db,"channelLikes/"+id+"/"+currentUser.uid);
try{const snap=await get(r);if(snap.exists()){await set(r,null);button.textContent="Follow";if(bell)bell.disabled=true}else{await set(r,{followedAt:Date.now(),notificationsEnabled:true});button.textContent="Following";if(bell)bell.disabled=false}}
catch(e){showMessage("Could not update your follow: "+e.message)}
}
async function toggleFollowNotifications(id,bell){
if(!currentUser)return showMessage("Log in to manage channel notifications.");
const r=ref(db,"channelLikes/"+id+"/"+currentUser.uid);
try{const snap=await get(r);if(!snap.exists())return showMessage("Follow this channel before changing its notification setting.");const d=snap.val()||{},enabled=d.notificationsEnabled!==false;await set(r,{...d,notificationsEnabled:!enabled,followedAt:Number(d.followedAt||Date.now())});bell.textContent=enabled?"Notifications off":"Notifications on"}
catch(e){showMessage("Could not update notification settings: "+e.message)}
}
const previousOpenChannel=openChannel;
openChannel=async function(id){
const result=await previousOpenChannel.apply(this,arguments);
if(currentChannelLikeUnsubscribe){currentChannelLikeUnsubscribe();currentChannelLikeUnsubscribe=null}
const button=document.getElementById("like-channel"),count=document.getElementById("channel-likes");
if(!id||!button||!count||id!==currentViewedChannelId||$("channel-view").style.display!=="block")return result;
let channelOwnerId="";
try{const ownerSnap=await get(ref(db,"channels/"+id+"/ownerId"));channelOwnerId=ownerSnap.val()||""}catch(e){console.warn("Could not read channel owner:",e)}
const isOwnChannel=!!currentUser&&(currentChannelId===id||channelOwnerId===currentUser.uid);
button.textContent=isOwnChannel?"Your channel":"Follow";button.style.display=currentUser&&!isOwnChannel?"inline-block":"none";
let bell=document.getElementById("thovid-channel-notify");
if(!bell){bell=document.createElement("button");bell.id="thovid-channel-notify";bell.type="button";button.insertAdjacentElement("afterend",bell)}
bell.style.display="none";
const refresh=async()=>{try{
const [followers,own]=await Promise.all([get(ref(db,"channelLikes/"+id)),currentUser?get(ref(db,"channelLikes/"+id+"/"+currentUser.uid)):Promise.resolve({exists:()=>false})]);
if(id!==currentViewedChannelId)return;
count.textContent=countFormat(Object.keys(followers.val()||{}).length);
if(isOwnChannel){button.textContent="Your channel";button.style.display="none";bell.style.display="none";return}
button.textContent=own.exists()?"Following":"Follow";bell.disabled=!own.exists()||!currentUser;
bell.style.display=own.exists()&&currentUser?"inline-block":"none";
bell.textContent=own.val?.()?.notificationsEnabled===false?"Notifications off":"Notifications on";
}catch(e){console.warn("Channel follower status:",e)}};
button.onclick=async()=>{await toggleFollow(id,button,bell);await refresh()};
bell.onclick=()=>toggleFollowNotifications(id,bell);
count.textContent="0";void refresh();return result;
};
notifyChannelSubscribers=async function(video,videoId){
if(!video?.channelId)return;
try{const snap=await get(ref(db,"channelLikes/"+video.channelId)),followers=snap.val()||{};
for(const uid of Object.keys(followers)){if(uid===currentUser?.uid)continue;const pref=await get(ref(db,"channelLikes/"+video.channelId+"/"+uid));if(pref.exists()&&pref.val()?.notificationsEnabled===false)continue;await createNotification(uid,{title:"New video posted",message:(video.title||"A creator")+" is now available.",type:"new_video",videoId,channelId:video.channelId})}
}catch(e){console.warn("Follower notifications could not be delivered:",e)}
};
const previousAddView=addVideoView;
addVideoView=async function(id,video){const result=await previousAddView.apply(this,arguments);try{const day=new Date().toISOString().slice(0,10);if(currentUser)void runTransaction(ref(db,"videos/"+id+"/viewHistory/"+day),n=>(Number(n)||0)+1).catch(()=>{})}catch(e){console.warn("Daily analytics history:",e)}return result};
const previousAnalytics=loadStudioAnalytics;
loadStudioAnalytics=async function(){
await previousAnalytics.apply(this,arguments);if(!currentUser||!currentChannelId)return;
try{
const [vs,fs,cs]=await Promise.all([get(ref(db,"videos")),get(ref(db,"channelLikes/"+currentChannelId)),get(ref(db,"videoComments"))]);
const all=vs.val()||{},mine=Object.entries(all).filter(([id,v])=>v&&v.ownerId===currentUser.uid&&!(v.scheduledAt&&Number(v.scheduledAt)>Date.now()));
const views=mine.reduce((n,[id,v])=>n+Number(v.views||0),0),watch=mine.reduce((n,[id,v])=>n+Number(v.watchSeconds||0),0),likes=mine.reduce((n,[id,v])=>n+Number(v.likes||0),0),dislikes=mine.reduce((n,[id,v])=>n+Number(v.dislikes||0),0),followers=Object.keys(fs.val()||{}).length,comments=cs.val()||{};
let commentCount=0;for(const [vid,by] of Object.entries(comments)){if(!all[vid]||all[vid].ownerId!==currentUser.uid||!by)continue;commentCount+=Object.keys(by).length;for(const c of Object.values(by))if(c?.replies)commentCount+=Object.keys(c.replies).length}
const engagement=views?(likes+dislikes+commentCount)/views*100:0,daily={};mine.forEach(([id,v])=>Object.entries(v.viewHistory||{}).forEach(([day,n])=>daily[day]=(daily[day]||0)+Number(n||0)));
const grid=document.getElementById("thovid-advanced-analytics")||document.createElement("div");grid.id="thovid-advanced-analytics";grid.className="studio-section";
grid.innerHTML='<h2>Advanced Analytics</h2><p class="watch-stat-note">Daily view history begins with this update. Older views remain included in lifetime totals.</p><div class="thovid-analytics-grid" id="thovid-analytics-metrics"></div><div class="studio-section"><h3>Views by day (last 14 days)</h3><div id="thovid-daily-views"></div></div><div class="studio-section"><h3>Top videos</h3><div id="thovid-top-videos"></div></div>';
const area=document.getElementById("studio-analytics");if(area&&!grid.isConnected)area.appendChild(grid);
const metrics=grid.querySelector("#thovid-analytics-metrics");const cards=[["Followers",followers],["Total views",views],["Average watch per view",views?formatWatchTime(watch/views):"—"],["Likes",likes],["Dislikes",dislikes],["Engagement rate",engagement.toFixed(1)+"%"],["Comments",commentCount]];
metrics.replaceChildren();cards.forEach(([label,value])=>{const c=document.createElement("div");c.className="thovid-analytics-card";const a=document.createElement("small");a.textContent=label;const b=document.createElement("strong");b.textContent=typeof value==="number"?value.toLocaleString():String(value);c.append(a,b);metrics.appendChild(c)});
const dailyBox=grid.querySelector("#thovid-daily-views");dailyBox.replaceChildren();const days=Array.from({length:14},(_,i)=>{const d=new Date();d.setDate(d.getDate()-(13-i));return d.toISOString().slice(0,10)});
days.forEach(day=>{const row=document.createElement("div");row.style.cssText="display:flex;justify-content:space-between;gap:10px;padding:5px;border-bottom:1px solid #ddd";const a=document.createElement("span");a.textContent=day;const b=document.createElement("strong");b.textContent=countFormat(daily[day]||0)+" views";row.append(a,b);dailyBox.appendChild(row)});
const top=grid.querySelector("#thovid-top-videos");top.replaceChildren();mine.slice().sort((a,b)=>Number(b[1].views||0)-Number(a[1].views||0)).slice(0,10).forEach(([id,v],i)=>{const row=document.createElement("div");row.style.cssText="display:flex;justify-content:space-between;gap:10px;padding:7px;border-bottom:1px solid #ddd";const a=document.createElement("span");a.textContent=(i+1)+". "+(v.title||"Untitled");const b=document.createElement("strong");b.textContent=countFormat(v.views||0)+" views";row.append(a,b);top.appendChild(row)});
}catch(e){console.warn("Advanced analytics:",e);showMessage("Advanced analytics could not fully load: "+e.message)}
};
})();

/* THOVID_GAMES_CHANNEL_RETURN_AND_SEARCH_V1 */
(function(){
const search=document.getElementById("games-search");
if(search&&!search.dataset.bound){search.dataset.bound="1";search.addEventListener("input",()=>{void loadGames()})}
let returnToGamesAfterChannel=false;
const previousOpenChannelForGames=openChannel;
openChannel=async function(channelId,...args){
if(document.getElementById("games-view")?.style.display==="block")returnToGamesAfterChannel=true;
return previousOpenChannelForGames.apply(this,[channelId,...args]);
};
document.addEventListener("click",async event=>{
const back=event.target.closest("#back-channel");
if(!back||!returnToGamesAfterChannel)return;
event.preventDefault();event.stopPropagation();event.stopImmediatePropagation();
returnToGamesAfterChannel=false;
try{history.replaceState({thovidRoute:true,type:"games"},"","/games")}catch(e){console.warn("ThoVid Games return URL:",e)}
cleanupChannel();
await thovidOldOpenGames();
},true);
})();

setupThoVidPreRoll=tvPreRoll;

/* THOVID_CLEAN_GAME_AND_CATEGORY_ROUTES_V1
Supports /games/<firebaseGameId> and /categories/<slug>.
Category routes use the correctly spelled /categories/<slug> path. */
(function(){
const originalReadRoute=thovidReadIncomingRoute;
const categoryNames={
all:"all",entertainment:"Entertainment",science:"Science",
documentary:"Documentary",horror:"Horror",
gaming:"Gaming",education:"Education",music:"Music",sports:"Sports",
news:"News",technology:"Technology",comedy:"Comedy",animation:"Animation",
vlog:"Vlogs",vlogs:"Vlogs",tutorials:"Tutorials",other:"Other"
};
thovidReadIncomingRoute=function(){
const routeParam=new URLSearchParams(location.search).get("route");
const path=decodeURIComponent(routeParam||location.pathname||"/").replace(/\/+$/,"");
let match=path.match(/^\/games\/([^/]+)$/i);
if(match)return {type:"game",id:match[1]};
match=path.match(/^\/categories\/([^/]+)$/i);
if(match){
const slug=match[1].toLowerCase();
return {type:"category",category:categoryNames[slug]||slug.replace(/[-_]+/g," ").replace(/\b\w/g,c=>c.toUpperCase())};
}
return originalReadRoute.apply(this,arguments);
};
const originalOpenGame=openGame;
let openingGameFromRoute=false;
openGame=async function(id,game){
if(tvGo("games","/games/"+encodeURIComponent(id)))return;
if(!openingGameFromRoute)thovidSetSimpleUrl("/games/"+encodeURIComponent(id),false,{thovidRoute:true,type:"game",id});
return originalOpenGame.apply(this,arguments);
};
const originalCloseGame=closeGame;
closeGame=function(){
thovidSetSimpleUrl("/games",true,{thovidRoute:true,type:"games"});
return originalCloseGame.apply(this,arguments);
};
const originalOpenIncoming=thovidOpenIncomingRoute;
thovidOpenIncomingRoute=async function(){
if(thovidIncomingRouteHandled)return;
const route=thovidReadIncomingRoute();
if(!route)return originalOpenIncoming.apply(this,arguments);
if(route.type!=="game"&&route.type!=="category")return originalOpenIncoming.apply(this,arguments);
if(route.type==="category"){
thovidIncomingRouteHandled=true;
const categorySlug=String(route.category||"all").toLowerCase().replace(/[^a-z0-9]+/g,"-");
thovidSetSimpleUrl("/categories/"+categorySlug,true,{thovidRoute:true,type:"category",category:route.category||"all"});
$("auth").style.display="none";
$("user-area").style.display=currentUser?"flex":"none";
showCategoriesTab(route.category||"all");
return;
}
if(!currentUser){
// Game browsing is public; keep the route pending until the database is ready.
$("auth").style.display="none";
}
thovidIncomingRouteHandled=true;
thovidSetSimpleUrl("/games/"+encodeURIComponent(route.id),true,{thovidRoute:true,type:"game",id:route.id});
try{
await openGames();
const snap=await get(ref(db,"games/"+route.id));
if(!snap.exists()){
showMessage("This ThoVid game could not be found.");
thovidSetSimpleUrl("/games",true,{thovidRoute:true,type:"games"});
return;
}
openingGameFromRoute=true;
try{await openGame(route.id,snap.val()||{});}finally{openingGameFromRoute=false;}
}catch(error){
console.error("ThoVid game link failed to load:",error);
showMessage("Could not open this game: "+(error.message||error));
}
};
window.addEventListener("popstate",()=>{
const route=thovidReadIncomingRoute();
if(route?.type==="game"||route?.type==="category"){
thovidIncomingRouteHandled=false;
void thovidOpenIncomingRoute();
}
});
})();


/* Dedicated URL routes for Subscriptions and Watch History. */
const thovidReadRouteBeforeAccountPages=thovidReadIncomingRoute;
thovidReadIncomingRoute=function(){
const raw=new URLSearchParams(location.search).get("route");
const path=decodeURIComponent(raw||location.pathname||"/").replace(/\/+$/,"")||"/";
if(path==="/subscriptions")return {type:"subscriptions"};
if(path==="/watchhistory"||path==="/watch-history")return {type:"watchhistory"};
return thovidReadRouteBeforeAccountPages.apply(this,arguments);
};
const thovidOpenRouteBeforeAccountPages=thovidOpenIncomingRoute;
thovidOpenIncomingRoute=async function(){
const route=thovidReadIncomingRoute();
if(route?.type==="subscriptions"||route?.type==="watchhistory"){
thovidIncomingRouteHandled=true;
["auth","app","channel-view","video-view","user-area"].forEach(id=>{const node=$(id);if(node)node.style.display="none"});
try{history.replaceState({thovidRoute:true,type:route.type},"",route.type==="subscriptions"?"/subscriptions":"/watchhistory")}catch(error){console.warn("ThoVid account route URL:",error)}
if(route.type==="subscriptions")window.thovidOpenSubscriptions?.(false);
else window.thovidOpenHistory?.(false);
return;
}
return thovidOpenRouteBeforeAccountPages.apply(this,arguments);
};
window.addEventListener("popstate",()=>{
const route=thovidReadIncomingRoute();
if(route?.type==="subscriptions"||route?.type==="watchhistory"){
thovidIncomingRouteHandled=false;
void thovidOpenIncomingRoute();
}
});

/* Public bridge for standalone page scripts outside this Firebase module. */
window.thovidPageData={thumbnail:loadThumbnailWithServerFallback,
channelArtworkImageUrl,
suspendFeed(id){
cleanupVideos();if(id!=="forums-view"){thovidForumCountsUnsubs.forEach(stop=>stop());thovidForumCountsUnsubs=[];}
if(id!=="channel-view")cleanupChannel();
if(id!=="dashboard-view")cleanupDashboard();
if(id!=="forums-view"&&thovidForumUnsub){thovidForumUnsub();thovidForumUnsub=null}
},
category:showCategoriesTab,
resetFeedSearch(){
if(document.body.classList.contains("category-page-active")||document.body.classList.contains("feed-search")){
$("category-view-controls").style.display="none";
$("recommended-heading").style.display="block";
$("recommendations").style.display="grid";
$("recommendations").replaceChildren();
document.body.classList.remove("category-page-active");
loadVideos();
}
searchRequestToken++;
categoryRequestToken++;
activeVideoCategory=null;
document.body.classList.remove("feed-search","category-page-active","channels-tab-active");
$("search-box").value="";
$("search-results").replaceChildren();
$("search-back-btn").style.display="none";
$("search-btn").dataset.searchActive="false";
$("search-btn").textContent="Search";
$("search-btn").setAttribute("aria-label","Search");
$("search-btn").title="Search";
},
get:async path=>path==="channels"?tvChannels():get(ref(db,path)),
set:async(path,value)=>set(ref(db,path),value),
currentUser:()=>currentUser,
getHistory:()=>getRecommendationHistory(),
openChannel:(id)=>openChannel(id),
openVideo:(video,id)=>openVideo(video,id,true),
goHome:()=>{
cleanupVideo();cleanupChannel();
if(thovidForumUnsub){thovidForumUnsub();thovidForumUnsub=null}thovidForumCountsUnsubs.forEach(stop=>stop());thovidForumCountsUnsubs=[];
["channel-view","video-view","subscriptions-view","history-view","explore-view"].forEach(id=>{const node=$(id);if(node)node.style.display="none"});
if(currentUser)showApp();else {showAuth();$("auth").style.display="none";}
showHomeTab();
},
renderExplore:async(category,host,requestToken)=>{
const [vSnap,cSnap]=await Promise.all([get(ref(db,"videos")),tvChannels()]);
const videos=vSnap.val()||{},channels=cSnap.val()||{},safeSearch=await isSafeSearchEnabled();
const matching=Object.entries(videos).filter(([id,v])=>{
if(!v||v.terminated||(safeSearch&&videoHasModerationWarning(v))||(v.banned&&banIsActive(v.ban))||(v.scheduledAt&&Number(v.scheduledAt)>Date.now()))return false;
if(channelIsUnavailable(channels[v.channelId]))return false;
return category==="all"||String(v.videoType||v.category||"").trim().toLowerCase()===category.toLowerCase();
}).sort((a,b)=>videoPublishedTimestamp(b[1])-videoPublishedTimestamp(a[1]));
if(requestToken!==window.thovidExploreRequest||!host||document.getElementById("explore-view")?.style.display==="none")return;
host.replaceChildren();
if(!matching.length){host.innerHTML='<p class="empty">No videos found in this category yet.</p>';return;}
renderCategoryCards(host,category,matching,channels);
}
};
// Expose shared bindings needed by classic-script add-ons such as Party Watch.
Object.defineProperty(window,"currentUser",{configurable:true,get:()=>currentUser});
Object.defineProperty(window,"isPremium",{configurable:true,get:()=>isPremium});
window.db=db;window.ref=ref;window.get=get;window.set=set;window.update=update;window.remove=remove;window.onValue=onValue;
window.tvLastMessages=id=>query(ref(db,"partyWatchRooms/"+id+"/messages"),limitToLast(100));
window.tvBlockedUser=tvBlocked;
window.showMessage=showMessage;window.refreshPremiumStatus=refreshPremiumStatus;
window.createNotification=createNotification;window.partyWatchApi=partyWatchApi;window.openVideo=openVideo;

/* ThoVid Premium creator upgrades: channel themes, announcements, linked channels,
channel Games tab, and a more useful Studio overview. */
const thovidMultiView=$("thovid-multichannel-view");
function thovidApplyChannelAppearance(channel){
const view=$("channel-view"),a=channel?.appearance||{};
if(!view)return;
const validColor=v=>/^#[0-9a-f]{6}$/i.test(String(v||""));
if(validColor(a.background)||validColor(a.accent)||a.font){
view.classList.add("thovid-channel-customized");
document.body.style.setProperty("--channel-page",validColor(a.background)?a.background:"#ffffff")
view.style.setProperty("--thovid-channel-bg",validColor(a.background)?a.background:"#ffffff");
view.style.setProperty("--thovid-channel-accent",validColor(a.accent)?a.accent:"#d6b34b");
view.style.setProperty("--thovid-channel-font",["Arial, sans-serif","Georgia, serif","Trebuchet MS, sans-serif","Verdana, sans-serif","Impact, sans-serif","monospace"].includes(a.font)?a.font:"Arial, sans-serif");
view.style.setProperty("--thovid-channel-title-font",["Arial, sans-serif","Georgia, serif","Trebuchet MS, sans-serif","Verdana, sans-serif","Impact, sans-serif","monospace"].includes(a.titleFont)?a.titleFont:(a.font||"Arial, sans-serif"));
view.style.setProperty("--thovid-channel-text",validColor(a.text)?a.text:"#111111");
view.style.setProperty("--thovid-channel-card",validColor(a.card)?a.card:"#ffffff");
}else{document.body.style.removeProperty("--channel-page");view.classList.remove("thovid-channel-customized");["--thovid-channel-bg","--thovid-channel-accent","--thovid-channel-font","--thovid-channel-title-font","--thovid-channel-text","--thovid-channel-card"].forEach(key=>view.style.removeProperty(key));}
const values={"bg":validColor(a.background)?a.background:"#ffffff","accent":validColor(a.accent)?a.accent:"#f5b301","font":a.font||"Arial, sans-serif","title-font":a.titleFont||a.font||"Arial, sans-serif","text":validColor(a.text)?a.text:"#111111","card":validColor(a.card)?a.card:"#ffffff"};
["premium-channel","settings-channel"].forEach(prefix=>Object.entries(values).forEach(([key,value])=>{const el=$(prefix+"-"+key);if(el)el.value=value;}));
}
async function thovidSaveChannelAppearance(prefix){
if(!currentUser||!currentChannelId)return showMessage("Open your channel first.");
if(!isPremium)return showMessage("Channel appearance customization requires Premium.");
const getValue=key=>$(prefix+"-"+key)?.value;
const status=$(prefix+"-design-status");
const appearance={background:getValue("bg"),accent:getValue("accent"),text:getValue("text"),card:getValue("card"),font:getValue("font"),titleFont:getValue("title-font"),updatedAt:Date.now()};
try{const targetId=$(prefix+"-target")?.value||currentChannelId;const snap=await get(ref(db,"channels/"+targetId));if(!snap.exists()||(snap.val()||{}).ownerId!==currentUser.uid)throw new Error("You can only customize a channel you own.");await update(ref(db,"channels/"+targetId),{appearance});if(status)status.textContent="Saved. Your public channel now uses this design.";thovidApplyChannelAppearance({appearance});}
catch(e){console.error("Channel design save:",e);if(status)status.textContent="Could not save: "+e.message;}
}
$("premium-channel-design-save")?.addEventListener("click",()=>thovidSaveChannelAppearance("premium-channel"));
$("settings-channel-design-save")?.addEventListener("click",()=>thovidSaveChannelAppearance("settings-channel"));
async function thovidLoadAppearanceTargets(){
if(!currentUser)return;
try{const mine=await findMyChannels();for(const prefix of ["premium-channel","settings-channel"]){const selector=$(prefix+"-target");if(!selector)continue;selector.replaceChildren();mine.forEach(([id,c])=>{const option=document.createElement("option");option.value=id;option.textContent=(c.name||"Channel")+(c.parentChannelId?" · Multi-Channel":" · Main channel");selector.appendChild(option);});selector.value=mine.some(([id])=>id===currentChannelId)?currentChannelId:(mine[0]?.[0]||"");const chosen=mine.find(([id])=>id===selector.value)?.[1];if(chosen)thovidApplyChannelAppearance(chosen);}}
catch(e){console.warn("Channel appearance targets:",e);}
}
for(const prefix of ["premium-channel","settings-channel"])$(prefix+"-target")?.addEventListener("change",async()=>{try{const id=$(prefix+"-target").value;if(!id)return;const snap=await get(ref(db,"channels/"+id));thovidApplyChannelAppearance(snap.val()||{});}catch(e){console.warn("Could not load selected channel theme:",e);}});

$("thovid-multichannel-menu")?.addEventListener("click",()=>openPremiumMultiChannels());
$("thovid-multichannel-back")?.addEventListener("click",()=>{thovidMultiView.style.display="none";if($("premium-view").style.display!=="block")showApp();});
async function thovidSyncMultiChannelMenu(){
const button=$("thovid-multichannel-menu");if(!button)return;if(!currentUser){button.style.display="none";return;}
try{const mine=await findMyChannels();const hasExtras=mine.some(([id,c])=>!!c?.parentChannelId);button.style.display=(isPremium||hasExtras)?"block":"none";}catch(e){button.style.display=isPremium?"block":"none";}
}
async function openPremiumMultiChannels(){
closeProfileMenu();if(!currentUser)return showMessage("Sign in to use ThoVid Multi-Channel.");
const active=await refreshPremiumStatus();const mine=await findMyChannels();const hasExtras=mine.some(([id,c])=>!!c?.parentChannelId);
if(!active&&!hasExtras){thovidMultiView.style.display="none";return showMessage("Creating ThoVid Multi-Channels requires active Premium membership.");}
$("premium-view").style.display="none";$("settings-view").style.display="none";$("dashboard-view").style.display="none";$("games-view").style.display="none";$("game-player-view").style.display="none";$("app").style.display="none";$("user-area").style.display="none";$("search-area").style.display="none";
thovidMultiView.style.display="block";await thovidLoadMultiChannels();
}
async function thovidSwitchActiveChannel(targetId,expectedParentId){
if(!currentUser)throw new Error("Sign in first.");
const channelSnap=await get(ref(db,"channels/"+targetId));
const channel=channelSnap.val()||{};
if(!channelSnap.exists()||channel.ownerId!==currentUser.uid)throw new Error("This channel does not belong to your account.");
if(expectedParentId&&channel.parentChannelId!==expectedParentId)throw new Error("This is not one of your linked channels.");
if(channel.terminated||(channel.banned&&banIsActive(channel.ban)))throw new Error("This channel is currently unavailable.");
await update(ref(db,"users/"+currentUser.uid),{channelId:targetId,channelName:channel.name||"My Channel"});
currentChannelId=targetId;
const switchMainButton=$("thovid-switch-main-menu");
if(switchMainButton)switchMainButton.style.display=channel.parentChannelId?"block":"none";
thovidMultiView.style.display="none";
await openDashboard();
await loadProfileButton();
showMessage("You are now using "+(channel.name||"your channel")+". Studio, uploads, channel settings, and posts will use this channel.");
}
$("thovid-switch-main-menu")?.addEventListener("click",async()=>{
try{
const activeSnap=await get(ref(db,"channels/"+currentChannelId));
const active=activeSnap.val()||{};
const mainId=active.parentChannelId||active.mainChannelId;
if(!mainId)throw new Error("Could not find your main channel.");
await thovidSwitchActiveChannel(mainId);
}catch(error){showMessage("Could not switch to your main channel: "+error.message);}
});
async function thovidLoadMultiChannels(){
const list=$("thovid-multichannel-list"),status=$("thovid-multichannel-status");if(!list||!currentUser)return;await refreshPremiumStatus();
const mine=await findMyChannels(),main=mine.find(([id,c])=>!c.parentChannelId)||mine[0];if(!main){list.textContent="Create your main channel before using Multi-Channel.";return;}
const linked=mine.filter(([id,c])=>c.parentChannelId===main[0]);const createButton=$("thovid-multichannel-create");const createPanel=$("thovid-multichannel-create-panel");const createNote=$("thovid-multichannel-create-note");
if(createButton)createButton.disabled=!isPremium||linked.length>=2;if(createPanel)createPanel.style.display=linked.length>=2?"none":"block";
if(createNote)createNote.textContent=isPremium?"Premium lets you create up to two extra channels (three total including your main channel).":"Your Premium membership has expired. You keep your existing Multi-Channels and can continue using and managing them, but creating another channel requires active Premium."; 
status.textContent="Main channel: "+(main[1].name||"My Channel")+" · "+(linked.length+1)+" of 3 total channels used.";list.replaceChildren();
if(!linked.length){const empty=document.createElement("p");empty.className="empty";empty.textContent="You have not created any other channels yet.";list.appendChild(empty);}
linked.forEach(([id,c])=>{
const row=document.createElement("div");row.className="channel";row.style.cssText="border:1px solid #ddd;background:#fff;padding:14px;margin:10px 0;display:flex;gap:8px;align-items:center;flex-wrap:wrap";
const details=document.createElement("div");details.style.cssText="flex:1;min-width:180px";const title=document.createElement("strong");title.textContent=c.name||"Additional channel";
const meta=document.createElement("p");meta.textContent="@"+(c.username||"no-username")+" · "+Number(c.likes||0)+" followers";meta.style.margin="5px 0";details.append(title,meta);
const open=document.createElement("button");open.textContent="View channel";open.onclick=()=>{thovidMultiView.style.display="none";openChannel(id);};
const manage=document.createElement("button");manage.textContent="Switch to this channel";manage.onclick=async()=>{try{await thovidSwitchActiveChannel(id,main[0]);}catch(e){showMessage("Could not switch channel: "+e.message);}};
const del=document.createElement("button");del.textContent="Delete channel";del.className="site-box-danger";del.onclick=()=>thovidDeleteMultiChannel(id,c.name||"this channel",main[0]);
row.append(details,open,manage,del);list.appendChild(row);
});
if(linked.length>=2)status.textContent+=" You have reached the three-channel limit.";await thovidSyncMultiChannelMenu();
}
async function thovidDeleteMultiChannel(channelId,channelName,mainChannelId){
if(!currentUser)return showMessage("Sign in to delete a channel.");
if(!confirm("Are you sure you want to permanently delete "+channelName+"? Its channel page, community posts, playlists, and follower records will be removed. Uploaded videos will remain published."))return;
if(!(currentUser.providerData||[]).some(p=>p.providerId==="password"))return showMessage("This account does not use email-and-password sign-in. Password confirmation is unavailable for this account.");
const password=prompt("Enter your ThoVid account password to confirm deleting "+channelName+".");if(password===null)return;if(!password)return showMessage("A password is required.");
try{await reauthenticateWithCredential(currentUser,EmailAuthProvider.credential(currentUser.email,password));
const snap=await get(ref(db,"channels/"+channelId));const channel=snap.val()||{};if(!snap.exists()||channel.ownerId!==currentUser.uid||channel.parentChannelId!==mainChannelId)throw new Error("You can only delete an extra channel that belongs to your account.");
await mediaRequest("/profile/remove-artwork",{channelId,kind:"both"});
tvChannelCache.clear();
const updates={};updates["channels/"+channelId]=null;updates["channelPlaylists/"+channelId]=null;updates["communityPosts/"+channelId]=null;updates["channelLikes/"+channelId]=null;await update(ref(db),updates);
if(currentChannelId===channelId){const mainSnap=await get(ref(db,"channels/"+mainChannelId));const main=mainSnap.val()||{};currentChannelId=mainChannelId;await update(ref(db,"users/"+currentUser.uid),{channelId:mainChannelId,channelName:main.name||"My Channel"});}
showMessage("The channel "+channelName+" was deleted.");await thovidLoadMultiChannels();
}catch(e){console.error("Delete Multi-Channel:",e);showMessage(e.code==="auth/invalid-credential"||e.code==="auth/wrong-password"?"Incorrect password. The channel was not deleted.":"Could not delete channel: "+e.message);}
}
$("thovid-multichannel-create")?.addEventListener("click",async()=>{
const button=$("thovid-multichannel-create"),name=$("thovid-multichannel-name").value.trim();if(!currentUser)return showMessage("Sign in to use ThoVid Multi-Channel.");
if(!await refreshPremiumStatus())return showMessage("Active Premium is required to create another channel. Your existing channels are still available.");
if(!name)return showMessage("Enter a channel name.");if(name.length>60)return showMessage("Channel names can contain up to 60 characters.");button.disabled=true;
try{const mine=await findMyChannels();const main=mine.find(([id,c])=>!c.parentChannelId)||mine[0];if(!main)throw new Error("Create your main channel first.");const linked=mine.filter(([id,c])=>c.parentChannelId===main[0]);if(linked.length>=2)throw new Error("You can have up to three channels total, including your main channel.");const newRef=push(ref(db,"channels"));await set(newRef,{name,ownerId:currentUser.uid,ownerEmail:currentUser.email||"",parentChannelId:main[0],mainChannelId:main[0],channelType:"multichannel",followDisabled:true,likes:0,description:"",createdAt:Date.now()});$("thovid-multichannel-name").value="";showMessage("Your new channel was created. Switch to it to upload videos and manage its content.");await thovidLoadMultiChannels();}
catch(e){console.error("Create Multi-Channel:",e);showMessage("Could not create channel: "+e.message);}
finally{button.disabled=false;}
});
async function thovidLoadChannelGames(channelId,channel){
const list=$("channel-games-list");if(!list)return;
list.innerHTML='<p class="empty">Loading games...</p>';
try{
const snap=await get(ref(db,"games")),games=snap.val()||{};
const rows=Object.entries(games).filter(([id,g])=>g&&g.status!=="hidden"&&g.status!=="removed"&&(String(g.channelId||"")===String(channelId)||(!g.channelId&&String(g.ownerId||"")===String(channel.ownerId))));
rows.sort((a,b)=>Number(b[1].createdAt||0)-Number(a[1].createdAt||0));list.replaceChildren();
if(!rows.length){list.innerHTML='<p class="empty">This channel has not published any games yet.</p>';return;}
rows.forEach(([id,g])=>{
const card=document.createElement("article");card.className="channel-game-card";
const img=document.createElement("img");img.src=g.thumbnail||NO_PROFILE;img.alt=(g.title||g.name||"Game")+" thumbnail";img.onerror=()=>img.src=NO_PROFILE;
const title=document.createElement("h4");title.textContent=g.title||g.name||"Untitled game";
const stats=document.createElement("p");stats.textContent=Number(g.views||0).toLocaleString()+" views · "+Number(g.likes||0).toLocaleString()+" likes";
const play=document.createElement("button");play.type="button";play.textContent="Play";play.onclick=()=>openGame(id,g);
card.append(img,title,stats,play);list.appendChild(card);
});
}catch(e){console.error("Channel Games tab:",e);list.innerHTML='<p class="empty">Could not load this channel’s games: '+String(e.message||"Unknown error").replace(/[<>]/g,"")+'</p>';}
}
async function thovidPublishChannelAnnouncement(remove=false){
if(!currentUser||!currentViewedChannelId)return;
const status=$("channel-announcement-status"),text=$("channel-announcement-input").value.trim();
try{
await update(ref(db,"channels/"+currentViewedChannelId),{announcement:remove?null:(text?{text,updatedAt:Date.now(),updatedBy:currentUser.uid}:null)});
status.textContent=remove?"Announcement removed.":"Announcement published.";
}catch(e){console.error("Channel announcement:",e);status.textContent="Could not save announcement: "+e.message;}
}
$("channel-announcement-publish")?.addEventListener("click",()=>thovidPublishChannelAnnouncement(false));
$("channel-announcement-clear")?.addEventListener("click",()=>thovidPublishChannelAnnouncement(true));
const thovidEnhancementOriginalOpenChannel= openChannel;
openChannel=async function(channelId){
$("channel-games-panel").style.display="none";
const result=await thovidEnhancementOriginalOpenChannel(channelId);
try{
const snap=await get(ref(db,"channels/"+channelId)),c=snap.val()||{};
thovidApplyChannelAppearance(c);
const isOwner=currentUser?.uid===c.ownerId;
$("channel-announcement-editor").style.display=isOwner?"block":"none";
$("channel-announcement-input").value=c.announcement?.text||"";
const announcement=$("channel-announcement");
announcement.textContent=String(c.announcement?.text||"");
announcement.style.display=c.announcement?.text?"block":"none";
if(isOwner){$("like-channel").style.display="none";}
else if(currentUser){$("like-channel").style.display="inline-block";}
}catch(e){console.warn("Channel extras:",e);}
return result;
};
function thovidLoadStudioOverviewVideos(videos){
const list=$("studio-overview-videos");if(!list||!currentUser)return;
try{
const mine=Object.entries(videos).filter(([id,v])=>v&&v.ownerId===currentUser.uid&&v.channelId===currentChannelId&&!(Number(v.scheduledAt)>Date.now())).sort((a,b)=>Number(b[1].uploaded||0)-Number(a[1].uploaded||0)).slice(0,5);
list.replaceChildren();
if(!mine.length){list.innerHTML='<p class="empty">No uploaded videos yet.</p>';return;}
mine.forEach(([id,v])=>{
const row=document.createElement("div");row.className="studio-video-item";
const img=document.createElement("img");img.loading="lazy";loadThumbnailWithServerFallback(img,v);
const info=document.createElement("div");info.className="studio-video-info";
const title=document.createElement("strong");title.textContent=v.title||"Untitled video";
const meta=document.createElement("p");meta.className="studio-video-meta";meta.textContent=Number(v.views||0).toLocaleString()+" views · "+Number(v.likes||0).toLocaleString()+" likes";
const view=document.createElement("button");view.textContent="View";view.onclick=()=>openVideo(v,id);
const edit=document.createElement("button");edit.textContent="Edit";edit.onclick=()=>openEditModal(v,id,title,img);
info.append(title,meta,view,edit);row.append(img,info);list.appendChild(row);
});
}catch(e){console.error("Studio overview videos:",e);list.innerHTML='<p class="empty">Could not load videos.</p>';}
}
/* Finish realtime channel and Studio metrics after the original page modules load. */
$("settings-shortcut")?.addEventListener("click",()=>setTimeout(thovidLoadAppearanceTargets,0));
function renderPremiumMetrics(channel,allVideos,mine,views,likes,watch,commentCount){
const panel=$("studio-advanced-analytics");
if(panel)panel.style.display=isPremium?"block":"none";
if(!isPremium)return;
const scheduled=Object.values(allVideos).filter(v=>v&&v.channelId===currentChannelId&&v.ownerId===currentUser.uid&&Number(v.scheduledAt)>Date.now()).length;
const put=(id,value)=>{const el=$(id);if(el)el.textContent=String(value);};
put("studio-prem-followers",Number(channel.likes||0).toLocaleString());
put("studio-prem-views-video",mine.length?Math.round(views/mine.length).toLocaleString():"0");
put("studio-prem-watch-view",views?(watch/views).toFixed(1)+"s":"0s");
put("studio-prem-engagement",(likes+commentCount).toLocaleString());
put("studio-prem-comments-rate",views?((commentCount/views)*1000).toFixed(1):"0");
put("studio-prem-scheduled",scheduled.toLocaleString());
}
const thovidBaseOpenGame=openGame;
let thovidGameReturnToChannel=false;
openGame=async function(id,game){
thovidGameReturnToChannel=$("channel-view")?.style.display==="block";
return thovidBaseOpenGame(id,game);
};
const thovidBaseCloseGame=closeGame;
closeGame=function(){
thovidBaseCloseGame();
if(thovidGameReturnToChannel){
thovidGameReturnToChannel=false;
$("games-view").style.display="none";
$("channel-view").style.display="block";
}
};


const thovidOriginalOpenPremium=openPremium;
openPremium=async function(){await thovidOriginalOpenPremium();};
const thovidOriginalStudioLoad=loadStudio;
loadStudio=async function(){
await thovidOriginalStudioLoad();
await thovidLoadAppearanceTargets();
try{
const snap=await get(ref(db,"channels/"+currentChannelId)),c=snap.val()||{};
const image=$("studio-sidebar-profile");if(image){image.src=channelArtworkImageUrl(c,"profile");image.onerror=()=>image.src=NO_PROFILE;}
const name=$("studio-sidebar-name");if(name)name.textContent=c.name||"My Channel";
const username=$("studio-sidebar-username");if(username)username.textContent=c.username?"@"+c.username:"";
const link=$("studio-sidebar-link");if(link){link.href="/channel="+encodeURIComponent(currentChannelId);link.onclick=e=>{e.preventDefault();closeDashboard().then(()=>openChannel(currentChannelId));};}
}catch(e){console.warn("Studio channel identity:",e);}
};



/* THOVID_COLLABORATIONS_AND_CHANNEL_NAMES_V1 */
(function(){
"use strict";
function getCollaboratorIds(video){
const ids=new Set(Array.isArray(video?.collaboratorChannelIds)?video.collaboratorChannelIds:[]);
Object.entries(video?.collaborationInvites||{}).forEach(([id,invite])=>{
if(invite?.status==="accepted")ids.add(id);
});
return [...ids].filter(id=>id&&id!==video?.channelId);
}
async function getChannel(id){
if(!id)return null;

const snap=await get(ref(db,"channels/"+id));
const value=snap.exists()?snap.val():null;

return value;
}
async function setFollowState(id,followButton,bellButton){
if(!currentUser){followButton.textContent="Follow";bellButton.disabled=true;return}
const snap=await get(ref(db,"channelLikes/"+id+"/"+currentUser.uid));
const data=snap.val();
followButton.textContent=snap.exists()?"Following":"Follow";
bellButton.disabled=!snap.exists();bellButton.style.display=snap.exists()?"inline-block":"none";
bellButton.textContent=snap.exists()&&data?.notificationsEnabled===false?"Notifications off":"Notifications on";
}
async function addFollowControls(host,id){
if(!host||!id||host.querySelector('[data-thovid-follow="'+id+'"]'))return;
const channel=await getChannel(id);
if(!channel||channelIsUnavailable(channel)||!host.isConnected||host.querySelector("[data-thovid-follow]"))return;
const owner=channel.ownerId===currentUser?.uid;
const controls=document.createElement("div");
controls.style.cssText="display:flex;gap:5px;align-items:center;flex-wrap:wrap;margin-left:auto";
const follow=document.createElement("button");
follow.type="button";follow.dataset.thovidFollow=id;follow.textContent="Follow";
const bell=document.createElement("button");
bell.type="button";bell.textContent="Notifications on";
if(owner||!currentUser)return;
follow.onclick=async e=>{
e.stopPropagation();if(!currentUser)return showMessage("Log in to follow channels.");
try{const r=ref(db,"channelLikes/"+id+"/"+currentUser.uid),snap=await get(r);
if(snap.exists())await remove(r);else await set(r,{followedAt:Date.now(),notificationsEnabled:true});
await setFollowState(id,follow,bell);
}catch(error){showMessage("Could not update your follow: "+error.message)}
};
bell.onclick=async e=>{
e.stopPropagation();if(!currentUser)return showMessage("Log in to manage channel notifications.");
try{const r=ref(db,"channelLikes/"+id+"/"+currentUser.uid),snap=await get(r);
if(!snap.exists())return showMessage("Follow this channel before changing notifications.");
const data=snap.val()||{},enabled=data.notificationsEnabled!==false;
await set(r,{...data,followedAt:data.followedAt||Date.now(),notificationsEnabled:!enabled});
await setFollowState(id,follow,bell);
}catch(error){showMessage("Could not update notifications: "+error.message)}
};
controls.append(follow,bell);host.appendChild(controls);
await setFollowState(id,follow,bell);
}
window.renderVideoCollaborationChannels=async function(video,token,videoId){
const primary=document.getElementById("video-channel-card");
if(!primary||token!==videoPageToken)return;
const generation=primary.renderGeneration=(primary.renderGeneration||0)+1;
await addFollowControls(primary,video.channelId);
// Read the latest record so an accepted collaboration is reflected even
// when the video object passed into this renderer was loaded earlier.
try{
const latestSnap=await get(ref(db,"videos/"+videoId));
if(latestSnap.exists())video={...video,...latestSnap.val()};
}catch(error){console.warn("Could not refresh collaboration list:",error);}
if(token!==videoPageToken||generation!==primary.renderGeneration)return;
const ids=getCollaboratorIds(video);
$("video-content")?.querySelectorAll(".thovid-collaborator-channel-card").forEach(node=>node.remove());
for(const id of ids){
if(token!==videoPageToken)return;
const channel=await getChannel(id);
if(token!==videoPageToken||generation!==primary.renderGeneration)return;
if(!channel||channelIsUnavailable(channel))continue;
const card=document.createElement("div");
card.className="video-channel-card thovid-collaborator-channel-card";
card.style.cssText="display:flex;align-items:center;gap:10px;margin-top:8px;padding:9px;border:1px solid #ddd;background:#fff;cursor:pointer";
const pic=document.createElement("img");pic.className="video-channel-pic";pic.src=channelArtworkImageUrl(channel,"profile");pic.onerror=()=>pic.src=NO_PROFILE;
const info=document.createElement("div");info.style.cssText="min-width:0;cursor:pointer";
const name=document.createElement("div");name.className="video-channel-name";name.textContent=channel.name||"Unnamed Channel";
const label=document.createElement("small");label.textContent="Collaborator";
info.append(name,label);

card.append(pic,info);
card.onclick=()=>{stopVideoPlayback();openChannel(id)};
// Stack each collaborator immediately below the owner channel card,
// which is positioned below the Like/Dislike action row.
const channelHost=primary.closest(".video-main-column")||primary.parentElement;
if(!channelHost)continue;
const existingCards=channelHost.querySelectorAll(".thovid-collaborator-channel-card");
const lastCard=existingCards.length?existingCards[existingCards.length-1]:primary;
lastCard.insertAdjacentElement("afterend",card);
await addFollowControls(card,id);
}
};
window.thovidRespondToCollaboration=async function(uid,notificationId,n,accept){
if(!currentUser||currentUser.uid!==uid)return showMessage("Sign in to accept this invitation.");
const videoId=String(n.videoId||""),channelId=String(n.collaboratorChannelId||"");
if(!videoId||!channelId)return showMessage("This collaboration invitation is incomplete.");
const videoRef=ref(db,"videos/"+videoId);
try{
const [videoSnap,channelSnap]=await Promise.all([get(videoRef),get(ref(db,"channels/"+channelId))]);
if(!videoSnap.exists()||!channelSnap.exists())throw new Error("The video or invited channel no longer exists.");
const video=videoSnap.val()||{},channel=channelSnap.val()||{};
const invite=video.collaborationInvites?.[channelId];
if(!invite||invite.invitedUid!==currentUser.uid||channel.ownerId!==currentUser.uid)throw new Error("This invitation is not assigned to your channel.");
if(invite.status!=="pending")throw new Error("This invitation has already been answered.");
if(accept){
// Write only the invitation's child fields. The invited channel owner is
// not the video owner, so a write at videos/{videoId} is denied by rules.
// The accepted invite itself is the authoritative collaborator record.
// This avoids requiring a non-owner to rewrite the video's owner-only array.
await set(ref(db,"videos/"+videoId+"/collaborationInvites/"+channelId+"/status"),"accepted");
await set(ref(db,"videos/"+videoId+"/collaborationInvites/"+channelId+"/acceptedAt"),Date.now());
await update(ref(db,"users/"+uid+"/notifications/"+notificationId),{read:true,collaborationResponse:"accepted"});
const fresh=(await get(videoRef)).val()||video;
if(typeof window.thovidNotifyChannelSubscribers==="function")void window.thovidNotifyChannelSubscribers(fresh,videoId);
showMessage("Collaboration accepted. The video now appears on both channels.");
}else{
await set(ref(db,"videos/"+videoId+"/collaborationInvites/"+channelId+"/status"),"declined");
await set(ref(db,"videos/"+videoId+"/collaborationInvites/"+channelId+"/declinedAt"),Date.now());
await update(ref(db,"users/"+uid+"/notifications/"+notificationId),{read:true,collaborationResponse:"declined"});
showMessage("Collaboration invitation declined.");
}
}catch(error){showMessage("Could not respond to collaboration: "+error.message)}
};
window.thovidNotifyChannelSubscribers=async function(video,videoId){
if(!video)return;
const acceptedInviteIds=Object.entries(video.collaborationInvites||{}).filter(([,invite])=>invite?.status==="accepted").map(([id])=>id);
const channelIds=[...new Set([video.channelId,...(Array.isArray(video.collaboratorChannelIds)?video.collaboratorChannelIds:[]),...acceptedInviteIds].filter(Boolean))];
for(const channelId of channelIds){
try{
const followers=(await get(ref(db,"channelLikes/"+channelId))).val()||{};
for(const uid of Object.keys(followers)){
if(uid===currentUser?.uid)continue;
const pref=followers[uid]||{};
if(pref.notificationsEnabled===false)continue;
const channel=await getChannel(channelId);
await createNotification(uid,{title:"New video posted",message:(video.title||"A creator")+" is now available on "+String(channel?.name||"a followed channel")+".",type:"new_video",videoId,channelId});
}
}catch(error){console.warn("Collaboration subscriber notification:",error)}
}
};

// ---------------- Party Watch browser experience ----------------
let thovidPartyRoomId=null, thovidPartyRoomUnsub=null, thovidPartyChatUnsub=null;
window.thovidPartyActive=()=>!!thovidPartyRoomId;
let thovidPartyPlaybackUnsub=null, thovidPartyVideoUnsub=null, thovidPartyPlayerCleanup=null;
let thovidPartyHost=false, thovidPartyLastVideoId="", thovidPartyApplyingRemote=false;
const pwEl=id=>document.getElementById(id==="open"?"party-watch-menu-btn":"thovid-party-"+id);
function pwStatus(message){const el=pwEl("status");if(el)el.textContent=String(message||"");}
function pwPanel(open=true){const panel=pwEl("panel");if(panel)panel.style.display=open?"block":"none";}
// Bridge the Party Watch module to the profile menu and notification scripts.
window.thovidOpenPartyWatch=function(){
pwPanel(true);
pwStatus(currentUser?"Create or join a Premium meeting.":"Sign in to use Party Watch.");
};
window.thovidAcceptPartyInvite=async function(roomId){
pwPanel(true);
await pwJoinRoom(roomId,false);
};
function pwDetach(){
for(const fn of [thovidPartyRoomUnsub,thovidPartyChatUnsub,thovidPartyPlaybackUnsub,thovidPartyVideoUnsub,thovidPartyPlayerCleanup]){try{fn?.()}catch{}}
thovidPartyRoomUnsub=thovidPartyChatUnsub=thovidPartyPlaybackUnsub=thovidPartyVideoUnsub=thovidPartyPlayerCleanup=null;
thovidPartyRoomId=null;thovidPartyHost=false;thovidPartyLastVideoId="";
pwEl("room").style.display="none";pwEl("start").style.display="block";
}
async function pwPremium(){
if(!currentUser)throw new Error("Sign in to ThoVid first.");
const active=await refreshPremiumStatus();
if(!active)throw new Error("Party Watch is available to active ThoVid Premium members only.");
}
async function pwCreate(){
try{await pwPremium();pwStatus("Creating meeting...");const data=await partyWatchApi("/party-watch/create",{method:"POST",body:"{}"});await pwJoinRoom(data.roomId,true);}
catch(e){pwStatus(e.message);showMessage(e.message);}
}
async function pwJoinRoom(roomId,alreadyCreated=false){
try{
if(!(currentUser))throw new Error("Sign in to join Party Watch.");
if(!alreadyCreated)await pwPremium();
const id=String(roomId||"").trim().toLowerCase();
if(!/^[a-f0-9]{32}$/.test(id))throw new Error("Enter a valid 32-character room code.");
pwStatus("Joining meeting...");
if(!alreadyCreated)await partyWatchApi("/party-watch/"+id+"/join",{method:"POST",body:"{}"});
pwDetach();thovidPartyRoomId=id;thovidPartyHost=alreadyCreated;
pwEl("start").style.display="none";pwEl("room").style.display="block";
pwEl("code").textContent=id;
pwEl("host-tools").style.display=thovidPartyHost?"block":"none";
pwEl("end").style.display=thovidPartyHost?"inline-block":"none";
pwEl("host-label").textContent=thovidPartyHost?"You are the host.":"You are a participant.";
pwStatus("Connected. Share the room code with invited members.");
const roomRef=ref(db,"partyWatchRooms/"+id);
thovidPartyRoomUnsub=onValue(roomRef,snap=>{
if(!snap.exists()){pwStatus("The host ended this meeting. The room and chat have been deleted.");pwDetach();return;}
const room=snap.val()||{};
if(!room.participants?.[(currentUser).uid]){pwStatus("You are no longer a member of this meeting.");pwDetach();return;}
thovidPartyHost=room.hostUid===(currentUser).uid;
pwEl("host-tools").style.display=thovidPartyHost?"block":"none";
pwEl("end").style.display=thovidPartyHost?"inline-block":"none";
pwEl("host-label").textContent=(thovidPartyHost?"Host":"Participant")+" · "+Object.keys(room.participants||{}).length+" in room";
});
thovidPartyChatUnsub=onValue(window.tvLastMessages(id),snap=>{
const items=Object.entries(snap.val()||{}).sort((a,b)=>Number(a[1]?.createdAt||0)-Number(b[1]?.createdAt||0)).slice(-100);
const box=pwEl("chat");box.innerHTML="";
for(const [,m] of items){const line=document.createElement("div");const name=document.createElement("strong");name.textContent=String(m.name||"ThoVid user")+": ";const msg=document.createElement("span");msg.textContent=String(m.text||"");line.append(name,msg);box.appendChild(line);}
box.scrollTop=box.scrollHeight;
});
thovidPartyVideoUnsub=onValue(ref(db,"partyWatchRooms/"+id+"/selectedVideo"),async snap=>{
const selected=snap.val();pwEl("selected").textContent=selected?.title||"No video selected yet.";
if(!selected?.videoId||selected.videoId===thovidPartyLastVideoId)return;
thovidPartyLastVideoId=selected.videoId;
pwStatus("Opening the room video...");
try{await openVideo({},selected.videoId,true);pwAttachPlayer();}
catch(e){pwStatus("Could not open selected video: "+e.message);}
});
thovidPartyPlaybackUnsub=onValue(ref(db,"partyWatchRooms/"+id+"/playback"),snap=>{
const state=snap.val();if(!state)return;
const player=document.getElementById("video-player");if(!player)return;
thovidPartyApplyingRemote=true;
const target=Math.max(0,Number(state.currentTime)||0);
if(Number.isFinite(target)&&Math.abs((player.currentTime||0)-target)>1.5){try{player.currentTime=target}catch{}}
if(state.paused){player.pause();}else{player.play().catch(()=>{});}
setTimeout(()=>{thovidPartyApplyingRemote=false;},350);
});
pwPanel(true);
}catch(e){pwStatus(e.message);showMessage(e.message);}
}
function pwAttachPlayer(){
try{thovidPartyPlayerCleanup?.()}catch{}
const player=document.getElementById("video-player");if(!player)return;
player.controls=thovidPartyHost;
const applyState=state=>{
if(!state||!player.isConnected)return;
thovidPartyApplyingRemote=true;
const target=Math.max(0,Number(state.currentTime)||0);
if(Math.abs((player.currentTime||0)-target)>1.5){try{player.currentTime=target}catch{}}
if(state.paused)player.pause();else player.play().catch(()=>{});
setTimeout(()=>{thovidPartyApplyingRemote=false;},350);
};
get(ref(db,"partyWatchRooms/"+thovidPartyRoomId+"/playback")).then(snap=>applyState(snap.val())).catch(()=>{});
const send=async()=>{
if(!thovidPartyRoomId||!thovidPartyHost||thovidPartyApplyingRemote)return;
try{await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/playback",{method:"POST",body:JSON.stringify({paused:player.paused,currentTime:player.currentTime||0})});}
catch(e){console.warn("Party Watch playback sync:",e.message);}
};
player.addEventListener("play",send);player.addEventListener("pause",send);player.addEventListener("seeked",send);
thovidPartyPlayerCleanup=()=>{player.removeEventListener("play",send);player.removeEventListener("pause",send);player.removeEventListener("seeked",send);};
}
async function pwSearchVideos(){
try{
if(!thovidPartyHost)throw new Error("Only the host can choose a video.");
const q=String(pwEl("search").value||"").trim().toLowerCase();
if(!q)throw new Error("Type a video title to search.");
const snap=await get(ref(db,"videos"));const all=snap.val()||{};
const found=Object.entries(all).filter(([,v])=>v&&!v.terminated&&!(v.banned)&&String(v.title||"").toLowerCase().includes(q)).slice(0,10);
const box=pwEl("search-results");box.innerHTML="";
if(!found.length){box.textContent="No matching videos found.";return;}
pwStatus("Showing the first "+found.length+" matching videos (maximum 10).");
for(const [id,v] of found){
const card=document.createElement("div");card.className="pw-card";
const img=document.createElement("img");img.alt="Video thumbnail";img.src=String(v.thumbnailUrl||v.thumbnail||v.thumbnailURL||"");img.onerror=()=>{img.style.visibility="hidden";};
const details=document.createElement("div");details.style.minWidth="0";
const title=document.createElement("strong");title.textContent=String(v.title||"Untitled");
const meta=document.createElement("div");meta.className="pw-muted";meta.textContent="Views: "+Number(v.views||v.viewCount||0).toLocaleString()+" · Likes: "+Number(v.likes||0).toLocaleString()+" · Dislikes: "+Number(v.dislikes||0).toLocaleString();
const choose=document.createElement("button");choose.type="button";choose.textContent="Choose this video";
choose.onclick=async()=>{choose.disabled=true;choose.textContent="Selecting...";pwStatus("Selecting video for everyone...");try{await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/video",{method:"POST",body:JSON.stringify({videoId:id})});pwStatus("Video selected for everyone.");}catch(e){pwStatus("Could not select video: "+e.message);}finally{choose.disabled=false;choose.textContent="Choose this video";}};
details.append(title,meta,choose);card.append(img,details);box.appendChild(card);
}
}catch(e){pwStatus(e.message);}
}
// The modal markup follows this script, so bind only after DOM parsing completes.
function pwInitControls(){
const required=["open","close","create","join","copy","search-btn","search","invite","chat-form","leave","end","panel","status"];
const missing=required.filter(id=>!pwEl(id));
if(missing.length){console.error("ThoVid Party Watch: missing HTML controls:",missing);return;}
pwEl("open").onclick=()=>{pwPanel(true);pwStatus(currentUser?"Create or join a Premium meeting.":"Sign in to use Party Watch.");};
pwEl("close").onclick=()=>pwPanel(false);
pwEl("create").onclick=pwCreate;
pwEl("join").onclick=()=>pwJoinRoom(pwEl("join-code").value,false);
pwEl("copy").onclick=()=>{if(thovidPartyRoomId)navigator.clipboard?.writeText(thovidPartyRoomId).then(()=>pwStatus("Room code copied."),()=>pwStatus("Copy failed; select the room code manually."));};
pwEl("search-btn").onclick=pwSearchVideos;
pwEl("search").addEventListener("keydown",e=>{if(e.key==="Enter"){e.preventDefault();pwSearchVideos();}});
pwEl("invite").onclick=async()=>{
try{const uid=String(pwEl("invite-uid").value||"").trim();if(!uid)throw new Error("Enter the invitee's ThoVid user ID.");await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/invite",{method:"POST",body:JSON.stringify({recipientUid:uid})});pwStatus("Invitation sent to that ThoVid user.");pwEl("invite-uid").value="";}
catch(e){pwStatus(e.message);}
};
for(const msg of ["Ready ✓","Pause please","👍","😂","❤️"]){
const b=document.createElement("button");b.type="button";b.textContent=msg;
b.onclick=()=>{pwEl("chat-input").value=msg;pwEl("chat-form").requestSubmit()};pwEl("chat-form").before(b)
}
pwEl("chat-form").addEventListener("submit",async e=>{
e.preventDefault();const message=String(pwEl("chat-input").value||"").trim();if(!message)return;
try{await tvPostLimit("chat");await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/message",{method:"POST",body:JSON.stringify({message})});pwEl("chat-input").value="";}
catch(error){pwStatus(error.message);}
});
pwEl("leave").onclick=async()=>{
if(!thovidPartyRoomId)return;
if(thovidPartyHost){pwStatus("The host must use End meeting for everyone.");return;}
try{await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/leave",{method:"POST",body:"{}"});pwDetach();pwStatus("You left the meeting. The host's room remains open.");}
catch(e){pwStatus(e.message);}
};
pwEl("end").onclick=async()=>{
if(!thovidPartyHost||!thovidPartyRoomId)return;
if(!confirm("End this meeting for everyone? The room, participants, and all chat messages will be permanently deleted."))return;
try{await partyWatchApi("/party-watch/"+thovidPartyRoomId+"/end",{method:"POST",body:"{}"});pwDetach();pwStatus("Meeting ended for everyone.");}
catch(e){pwStatus(e.message);}
};
}
if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",pwInitControls,{once:true});
else pwInitControls();

})();


function tvDateKey(){return new Date().toLocaleDateString("sv-SE",{timeZone:"America/Toronto"})}
function tvDaily(rows){
 const date=tvDateKey(),recent=tvRead("daily",[]),today=recent.find(x=>x.date===date)
 const matches=(r,x)=>x&&(x.id===r.id||x.thumb&&x.thumb===r.video.thumbnailFileId)
 let pick=rows.find(r=>matches(r,today))
 if(!pick){
 let pool=rows
 for(const old of recent){
 const rest=pool.filter(r=>!matches(r,old))
 if(rest.length)pool=rest
 }
 pick=pool[Math.floor(Number(date.replaceAll("-",""))%pool.length)]
 tvSave("daily",[{date,id:pick.id,thumb:pick.video.thumbnailFileId},...recent.filter(x=>x.date!==date)].slice(0,8))
 }
 return pick
}
let tvToday=tvDateKey(),tvFollowCache
setInterval(()=>{if(!document.hidden&&tvToday!==tvDateKey()&&$("tv-shelves").offsetWidth){tvToday=tvDateKey();loadVideos()}},30000)
async function tvDiscovery(rows,channels,host,gen,shelf){
 if(!tvFollowCache||tvFollowCache.until<Date.now())tvFollowCache={until:Date.now()+90000,data:get(ref(db,"channelLikes")).then(s=>s.val()||{}).catch(()=>({}))}
 const follows=await tvFollowCache.data
 if(gen!==tvHomeGeneration)return
 if(currentUser)shelf("From Your Subscriptions",rows.filter(x=>follows[x.video.channelId]?.[currentUser.uid]))
 const buckets=new Map(),week=604800000,now=Date.now(),before=tvRead("viewSamples",[]).filter(x=>now-x.at<week)
 for(const {video:v} of rows){
 const id=v.channelId,c=channels[id]
 if(!c||!id)continue
 if(!buckets.has(id)){
 const fans=Object.values(follows[id]||{})
 buckets.set(id,{id,name:c.name||c.username||"Channel",fans:fans.length,newFans:fans.filter(x=>x?.followedAt>now-week).length,views:0,first:videoPublishedTimestamp({uploaded:c.createdAt})||now})
 }
 const b=buckets.get(id)
 b.views+=Number(v.views)||0
 b.first=Math.min(b.first,videoPublishedTimestamp(v)||b.first)
 }
 const list=[...buckets.values()]
 for(const b of list)b.gain=Math.max(0,b.views-(before[0]?.views?.[b.id]??b.views))+10*b.newFans
 if(!before.length||now-before.at(-1).at>86400000)tvSave("viewSamples",[...before,{at:now,views:Object.fromEntries(list.map(b=>[b.id,b.views]))}])
 function group(label,items){
 if(!items.length)return
 const section=tvNode("section"),grid=tvNode("div")
 grid.className="tv-grid"
 for(const b of items.slice(0,4)){
 const a=tvNode("a",b.name)
 a.href="/channel="+encodeURIComponent(b.id)
 a.className="creator-link"
 a.append(tvNode("small",b.fans+(b.fans===1?" follower · ":" followers · ")+b.views+" views"))
 grid.append(a)
 }
 section.append(tvNode("h2",label),grid);host.append(section)
 }
 group("Rising Channels",list.filter(b=>b.gain>0).sort((a,b)=>b.gain-a.gain))
 group("New Creators",list.filter(b=>b.first>now-30*86400000).sort((a,b)=>b.first-a.first))
 group("Discover Small Channels",list.filter(b=>b.fans<100).sort((a,b)=>a.fans-b.fans))
}
function tvRefresh(){
 if(!tvCards||!Object.keys(tvCards).length)return loadVideos()
 const host=$("recommendations"),seen=new Set([...host.children].map(x=>x.dataset.recId))
 tvChannels().then(async s=>{
 const channels=s.val()||{},safeSearch=await isSafeSearchEnabled()
 const rows=buildRecommendedVideoList(tvCards,channels,{safeSearch})
 const shuffled=rows.map((r,i)=>({...r,rank:(seen.has(r.id)?100:0)+Math.random()*12+i})).sort((a,b)=>a.rank-b.rank)
 const ads=(!isPremium&&(!currentUser||premiumStatusKnown))?(await getThoVidActiveAds(tvCards,channels)).filter(ad=>!(safeSearch&&videoHasModerationWarning(tvCards[ad.videoId]))).map(ad=>createThoVidAdCard(tvCards[ad.videoId],ad.videoId)):[]
 const cards=shuffled.filter(x=>!ads.some(a=>a.dataset.recId===x.id)).slice(0,36).map(x=>{
 const el=createVideoElement(x.video,x.id,channels);el.dataset.recId=x.id;return el})
 host.replaceChildren(...ads,...cards)
 }).catch(()=>showMessage("Could not refresh videos. Try again."))
}
function tvSource(){
 const p=location.pathname
 return p.startsWith("/channel=")?"Channel":p.startsWith("/search")?"Search":p.startsWith("/video=")?"Suggested":p==="/"?"Home":"Other"
}
function tvGo(page,path){
 if(document.body.dataset.page===page)return false
 const url=new URL("/"+page+".html",location.origin)
 url.searchParams.set("route",path)
 if(page==="watch")url.searchParams.set("from",tvSource())
 location.assign(url);return true
}
function tvStudio(op,data={}){return tvRequest("/studio-tools",{op,...data})}
async function tvDigest(file){
 const hash=async buf=>new Uint8Array(await crypto.subtle.digest("SHA-256",buf))
 const parts=new Uint8Array(Math.ceil(file.size/4194304)*32)
 for(let i=0;i<file.size;i+=4194304)parts.set(await hash(await file.slice(i,i+4194304).arrayBuffer()),i/4194304*32)
 return Array.from(await hash(parts),n=>n.toString(16).padStart(2,"0")).join("")
}
async function tvInsights(id,mine,views){
 const area=$("tv-insights")
 area.replaceChildren(tvNode("h3","Audience and milestones"))
 const fans=Object.values((await get(ref(db,"channelLikes/"+id))).val()||{})
 if(id!==currentChannelId)return
 const goal=n=>[1,5,10,25,50,100,250,500,1000,5000,10000,100000,1000000].find(x=>x>n)||n*2
 for(const [label,n] of [["Followers",fans.length],["Views",views],["Uploads",mine.length]]){
 const bar=tvNode("progress");bar.max=goal(n);bar.value=n
 const row=tvNode("p",label+" · "+n+" / "+bar.max+" ");row.append(bar);area.append(row)
 }
 const {stats:s}=await tvStudio("stats",{id})
 if(id!==currentChannelId)return
 area.append(tvNode("p","Returning viewers · "+(s?.returning||0)+" signed-in viewers watched on different days"),tvNode("h4","Traffic sources"))
 for(const [name,count] of Object.entries(s?.sources||{}))area.append(tvNode("div",name+" · "+count+" plays"))
 area.append(tvNode("h4","Audience retention · average time watched"))
 if(!s?.plays)area.append(tvNode("p","New signed-in plays will appear here."))
 for(const [key,v] of mine)if(s?.plays?.[key])area.append(tvNode("p",v.title+" · "+formatWatchTime(Math.round((s.watched?.[key]||0)/s.plays[key]))+" per play"))
}
function tvTools(){
 if(["channel","watch","games"].includes(document.body.dataset.page)){
 const note=tvNode("p","Loading "+({channel:"channel",watch:"video",games:"games"}[document.body.dataset.page])+"…")
 note.setAttribute("role","status")
 document.querySelector("header").after(note)
 const view=$({channel:"channel-view",watch:"video-view",games:"games-view"}[document.body.dataset.page])
 const done=()=>{if(view.style.display==="block"||!document.body.classList.contains("dedicated")){note.remove();observer.disconnect()}}
 const observer=new MutationObserver(done)
 observer.observe(view,{attributes:true,attributeFilter:["style"]})
 setTimeout(()=>{if(note.isConnected){note.textContent="Still waiting for this page. ";note.append(tvButton("Go home",()=>location.assign("/")))}},12000)
 done()
 }

 document.addEventListener("click",e=>{
 const el=e.target.closest("#back-channel,#back-to-app,#games-back,#nav-home,#thovid-sidebar-home")
 if(!el||document.body.dataset.page==="index")return
 e.preventDefault();e.stopImmediatePropagation()
 if(["back-channel","back-to-app","games-back"].includes(el.id)&&document.referrer.startsWith(location.origin+"/")&&history.length>1)history.back()
 else location.assign("/")
 },true)

 $("recommended-heading").append(tvButton("Refresh recommendations",tvRefresh))
 for(const prefix of ["premium-channel","settings-channel"]){
 const el=k=>$(prefix+"-"+k)
 el("design-save")?.before(tvButton("Preview channel",async()=>{
 const channel=(await get(ref(db,"channels/"+(el("target").value||currentChannelId)))).val()
 if(!channel)throw Error("Select a channel first.")
 const d=tvNode("dialog"),h=tvNode("h2",channel.name),card=tvNode("article",channel.description||"Your videos will appear here.")
 d.className="tv-preview"
 d.style.background=el("bg").value;d.style.color=el("text").value;d.style.fontFamily=el("font").value
 h.style.fontFamily=el("title-font").value;h.style.borderBottom="4px solid "+el("accent").value
 card.style.background=el("card").value;card.style.padding="16px"
 if(channel.banner&&/^https:\/\//.test(channel.banner)){const img=tvNode("img");img.src=channel.banner;img.alt="Channel banner";img.style.cssText="width:100%;max-height:140px;object-fit:cover";d.append(img)}
 d.append(h,tvNode("p","Videos · Playlists · Community"),card,tvButton("Close preview",()=>d.close()))
 d.onclose=()=>d.remove();document.body.append(d);d.showModal()
 }))
 }
 for(const host of [$("ban-view"),$("settings-view")]){
 const panel=tvNode("details"),input=tvNode("textarea")
 input.placeholder="Which decision should we review, and why?";input.maxLength=1200
 panel.className="settings-group"
 panel.append(tvNode("summary","Appeal a moderation decision"),input,tvButton("Submit appeal",async()=>{
 await tvStudio("appeal",{message:input.value});input.value="";showMessage("Appeal submitted.")
 }))
 host.append(panel)
 }
 const review=tvNode("div")
 $("back-moderation").after(tvButton("Appeals and activity",async()=>{
 if(review.childElementCount)return review.replaceChildren()
 const data=await tvStudio("review")
 review.append(tvNode("h3","Open appeals"))
 if(!data.pending)review.append(tvNode("p","No open appeals."))
 for(const [id,item] of Object.entries(data.pending||{})){
 const row=tvNode("section"),input=tvNode("textarea")
 input.placeholder="Response to this user";input.maxLength=800
 row.append(tvNode("strong",id),tvNode("p",item.note),input,tvButton("Send response and close",async()=>{
 await tvStudio("resolve",{id,message:input.value});row.remove()
 }))
 review.append(row)
 }
 review.append(tvNode("h3","Recent moderator activity"))
 for(const e of Object.values(data.events||{}).reverse())review.append(tvNode("p",new Date(e.now).toLocaleString()+" · "+e.actor+" · "+e.action+" · "+e.target))
 }),review)
 const banner=tvNode("aside");banner.id="maintenance";banner.hidden=true
 document.querySelector("header").after(banner)
 onValue(ref(db,"siteContent/maintenance"),s=>{banner.textContent=String(s.val()||"");banner.hidden=!s.val()},()=>{})
 $("admin-send-announcement").after(tvButton("Show maintenance banner",async()=>{
 if(!isAdmin)return
 const note=$("admin-announcement-message").value.trim()
 if(!note)throw Error("Enter a maintenance message.")
 await set(ref(db,"siteContent/maintenance"),note.slice(0,500))
 }),tvButton("Clear banner",()=>isAdmin&&set(ref(db,"siteContent/maintenance"),null)))
 tvStreams()
}
function tvStreams(){
 const panel=tvNode("section"),list=tvNode("div"),form=tvNode("details"),name=tvNode("input"),time=tvNode("input")
 name.placeholder="Stream title";name.maxLength=100;time.type="datetime-local";time.setAttribute("aria-label","Stream start time")
 form.append(tvNode("summary","Schedule a stream"),name,time)
 for(const cancel of [false,true])form.append(tvButton(cancel?"Cancel my schedule":"Save schedule",async()=>{
 if(!currentChannelId)throw Error("Sign in and select your channel.")
 await tvStudio("schedule",{id:currentChannelId,title:name.value,time:cancel?null:new Date(time.value).getTime()||0})
 form.open=false;showMessage(cancel?"Schedule removed.":"Scheduled. Start your stream manually at the chosen time.")
 }))
 panel.append(form,list);$("thovid-live-start").after(panel)
 let rows=[]
 function tick(){
 for(const [label,item,id] of rows){
 const seconds=Math.ceil((item.time-Date.now())/1000)
 label.textContent=seconds>0?"Starts in "+Math.floor(seconds/3600)+"h "+Math.floor(seconds/60)%60+"m "+seconds%60+"s":"Scheduled start reached"
 const key="remind-"+id
 if(seconds<=300&&seconds>0&&tvRead(key,0)===item.time){tvSave(key,0);showMessage(item.name+" starts in under five minutes. Open Live to watch.")}
 if(seconds<=-3600)label.parentElement.hidden=true
 }
 }
 onValue(ref(db,"siteContent/upcomingStreams"),snap=>{
 rows=[];list.replaceChildren()
 for(const [id,item] of Object.entries(snap.val()||{}).sort((a,b)=>a[1].time-b[1].time)){
 if(!item||item.time<Date.now()-3600000)continue
 const box=tvNode("article"),label=tvNode("span"),key="remind-"+id
 const btn=tvButton("Remind me",b=>{
 const enabled=tvRead(key,0)!==item.time
 tvSave(key,enabled?item.time:0);b.textContent=enabled?"Cancel reminder":"Remind me"
 if(enabled)showMessage("Keep ThoVid open on this device for a reminder five minutes before the stream.")
 })
 if(tvRead(key,0)===item.time)btn.textContent="Cancel reminder"
 box.append(tvNode("h3",item.name),tvNode("p",item.channel+" · "+new Date(item.time).toLocaleString()),label,btn)
 list.append(box);rows.push([label,item,id])
 }
 tick()
 },()=>{})
 setInterval(tick,1000)
}

// Portrait videos use the normal watch permissions, comment and vote handlers.
function tvShortMetadata(v){
const seconds=Math.max(0,...[v?.durationSeconds,v?.duration].map(Number).filter(n=>Number.isFinite(n)&&n>0));
const width=Number(v?.videoWidth),height=Number(v?.videoHeight);
const ratio=width>0&&height>0?width/height:Number(v?.aspectRatio)||0;
return {seconds,ratio};
}
function tvShortCandidate(v,summary=false){
if(!v||v.liveStream)return false;
const {seconds,ratio}=tvShortMetadata(v);
// Older mirrors sometimes set isShort=false when duration is missing.
if(v.isShort===false&&!(summary&&!seconds&&ratio>0&&ratio<1))return false;
return seconds<=60&&(ratio>0?ratio<1:v.isShort===true);
}
function tvPortrait(v){
return tvShortCandidate(v)&&tvShortMetadata(v).seconds>0&&tvShortMetadata(v).ratio>0;
}
function tvShortRecordKey(v){
return String(v?.driveFileId||v?.videoUrl||"")+"|"+String(v?.publishedAt||v?.uploaded||"");
}
function tvShortWasRejected(id,v){
return tvRead("shortRejected176",{})[id]===tvShortRecordKey(v);
}
function tvRejectShort(id,v){
const entries=Object.entries(tvRead("shortRejected176",{})).filter(([k])=>k!==id);
entries.push([id,tvShortRecordKey(v)]);
tvSave("shortRejected176",Object.fromEntries(entries.slice(-500)));
}
let tvWatchRelease=null,tvPinned="",tvShortContext=[];
let tvFullCatalog=null;
async function tvCatalog(){
if(tvCardsAt&&Date.now()-tvCardsAt<60000)return tvCards;
const stamp=Number((await get(ref(db,"videoSummaryConfig/refreshed")).catch(()=>null))?.val());
if(stamp>Date.now()-300000){
const snap=await get(ref(db,"videoSummaries")).catch(()=>null);
if(snap?.exists())return snap.val();
}
const rows=(await get(ref(db,"videos"))).val()||{};
tvFullCatalog={rows,at:Date.now()};
setTimeout(()=>{if(tvFullCatalog&&Date.now()-tvFullCatalog.at>=60000)tvFullCatalog=null},61000);
return rows;
}
async function tvShortIds(channel,refresh=false){
const [all,channels,safe]=await Promise.all([refresh?get(ref(db,"videos")).then(s=>s.val()||{}):tvCatalog(),tvChannels(),isSafeSearchEnabled()]);
const rows=channels.val()||{};
const collect=records=>Object.keys(records).filter(id=>{
const v=records[id];
return tvShortCandidate(v,v?.hasMedia===true)&&(!channel||channel===v.channelId)&&!v.banned&&!v.terminated&&!v.private&&
!["private","unlisted"].includes(v.visibility)&&!(v.scheduledAt>Date.now())&&(!v.premiumOnly||isPremium||v.ownerId===currentUser?.uid)&&
(v.driveFileId||v.videoUrl||v.hasMedia)&&!tvBlocked(v.ownerId)&&!channelIsUnavailable(rows[v.channelId])&&!(safe&&videoHasModerationWarning(v))&&
!tvShortWasRejected(id,v);
});
const ids=collect(all);
if(ids.length||refresh)return ids;
// The homepage may be using an old summary that omitted duration/format.
// Recheck the authoritative video records once before declaring the feed empty.
return collect((await get(ref(db,"videos"))).val()||{});
}
function tvShuffleShorts(ids){
const seen=tvRead("shortSeen",[]),last=seen.at(-1);
let fresh=ids.filter(id=>!seen.includes(id));
if(ids.length&&!fresh.length){fresh=ids.slice();tvSave("shortSeen",[])}
for(let i=fresh.length-1;i>0;i--){const j=Math.floor(Math.random()*(i+1));[fresh[i],fresh[j]]=[fresh[j],fresh[i]]}
if(fresh.length>1&&fresh[0]===last)[fresh[0],fresh[1]]=[fresh[1],fresh[0]];
return fresh;
}
const tvFeedStep=Symbol("shorts");
function tvReadFeed(){
try{
const saved=JSON.parse(sessionStorage.getItem("tv:shorts"));
if(Array.isArray(saved?.ids)&&Date.now()-saved.at<3600000)return saved;
}catch{}
return {ids:[]};
}
function tvRememberShorts(ids,entry=null){
try{sessionStorage.setItem("tv:shorts",JSON.stringify({ids,entry,at:Date.now()}))}catch{}
}
async function tvEnterShorts(){
if(tvShortTime().used>=600000){
if(location.pathname==="/shorts")showApp();
return showMessage("You’ve used your 10 minutes of Shorts today. The feed reopens at midnight.");
}
const ids=tvShuffleShorts(await tvShortIds());
if(!ids.length)return showMessage("No public ThoVid Shorts yet. Upload a portrait clip of 60 seconds or less.");
tvRememberShorts(ids,ids[0]);
if(document.body.dataset.page==="watch")await tvAdvance(ids,ids[0],1,null);
else await openVideo({},ids[0]);
}
// Check the full record before changing the URL or dismantling the current player.
// Pass the same snapshot to the normal access checks to avoid a second download.
async function tvAdvance(ids,start,step,previous,excluded=new Set(),refreshed=false){
const token=videoPageToken;
const rejected=new Set(excluded);
const candidates=step>0?ids.slice(ids.indexOf(start)):ids.slice(0,ids.indexOf(start)+1).reverse();
if(previous&&!candidates.includes(previous))candidates.push(previous);
for(const id of candidates){
if(!id||rejected.has(id))continue;
if(id===previous&&$("video-player")?.dataset.shortKey===id){
tvRememberShorts(ids.filter(k=>!rejected.has(k)));
return false;
}
let snapshot;
try{snapshot=await get(ref(db,"videos/"+id))}catch{continue}
if(token!==videoPageToken||tvShortTime().used>=600000)return;
const v=snapshot.val();
if(!tvShortCandidate(v)||tvShortWasRejected(id,v)||v.private||["private","unlisted"].includes(v.visibility)||v.banned||v.terminated||v.scheduledAt>Date.now()||tvBlocked(v.ownerId)||v.premiumOnly&&!isPremium&&v.ownerId!==currentUser?.uid||!(v.videoUrl||v.driveFileId)){
rejected.add(id);continue;
}
const valid=ids.filter(k=>!rejected.has(k));
tvRememberShorts(valid);
await openVideo({shortStep:true,[tvFeedStep]:{snapshot,ids:valid,step,previous,refreshed}},id);
return true;
}
if(token===videoPageToken&&!previous&&!refreshed&&tvShortTime().used<600000){
const more=tvShuffleShorts((await tvShortIds(null,true).catch(()=>[])).filter(id=>!rejected.has(id)&&!ids.includes(id)));
if(token!==videoPageToken)return;
if(more.length)return tvAdvance(more,more[0],1,null,rejected,true);
}
if(token===videoPageToken){
cleanupVideo();
document.body.classList.add("watching-short");
const retry=tvButton("Try again",tvEnterShorts);
$("video-content").replaceChildren(tvNode("p","No more playable Shorts available right now."),retry);
$("video-view").style.display="block";
}
return false;
}
function tvActualShort(player){
if(player.readyState<1)return "pending";
const seconds=player.duration,w=player.videoWidth,h=player.videoHeight;
if(Number.isFinite(seconds)&&seconds>60||w>0&&h>0&&h<=w)return "invalid";
if(Number.isFinite(seconds)&&seconds>0&&w>0&&h>w)return "valid";
return "pending";
}
function tvAwaitShortMetadata(player,token){
const initial=tvActualShort(player);
if(initial!=="pending")return Promise.resolve(initial);
return new Promise(resolve=>{
let timer,watch,done=false;
const finish=status=>{
if(done)return;
done=true;clearTimeout(timer);clearInterval(watch);
for(const name of ["loadedmetadata","durationchange","resize","thovid-stream-failed","error"])player.removeEventListener(name,inspect);
resolve(status);
};
function inspect(event){
if(token!==videoPageToken||!player.isConnected)return finish("cancelled");
const status=tvActualShort(player);
if(status!=="pending")finish(status);
else if(event?.type==="thovid-stream-failed"||event?.type==="error"&&!player.tvDispose)finish("unavailable");
}
for(const name of ["loadedmetadata","durationchange","resize","thovid-stream-failed","error"])player.addEventListener(name,inspect);
timer=setTimeout(()=>finish("unavailable"),20000);
watch=setInterval(inspect,250);
inspect();
});
}
function tvShortTime(){
const now=new Date(),day=now.toLocaleDateString("sv-SE");
const saved=tvRead("shortTime",{});
return {day,used:saved.day===day?Math.max(0,Number(saved.used)||0):0};
}
function tvShortPlayer(player,video,key,main,heading,description,wrap,actions){
const controls=tvNode("div"),time=tvNode("strong"),views=tvNode("span",Number(video.views||0).toLocaleString());
views.dataset.videoViewCount="";
controls.className="short-controls";
let ids=[],locked=false;
let moving=false;
const move=async step=>{
if(moving||tvShortTime().used>=600000)return;
const next=ids[ids.indexOf(key)+step];
if(!next)return;
moving=true;
try{
if(await tvAdvance(ids,next,step,key)===false){
configure(tvReadFeed().ids);
return;
}
const controls=$("video-content").querySelector(".short-controls");
if(controls&&matchMedia("(max-width: 959px)").matches&&controls.getBoundingClientRect().top>innerHeight*.25)controls.scrollIntoView({block:"start"});
}finally{moving=false}
};
const up=tvNode("button","↑ Up"),down=tvNode("button","↓ Down");
up.type=down.type="button";up.onclick=()=>move(-1);down.onclick=()=>move(1);
up.disabled=down.disabled=true;
controls.append(tvNode("b","ThoVid Shorts"),time);
const stage=tvNode("div"),left=tvNode("div"),right=tvNode("div");
stage.className="short-stage";left.className="short-reactions";right.className="short-navigation";
right.append(up,down);
const panel=tvNode("aside"),close=tvNode("button","Close ×"),toggle=tvNode("button","Comment");
panel.id="short-discussion";panel.hidden=true;panel.setAttribute("aria-label","Comments");
toggle.type=close.type="button";
toggle.setAttribute("aria-controls",panel.id);toggle.setAttribute("aria-expanded","false");
const comments=main.querySelector("#comments-section");
panel.append(close,comments);main.append(panel);
function showDiscussion(open){
main.classList.toggle("discussion-open",open);panel.hidden=!open;toggle.setAttribute("aria-expanded",String(open));
if(open)(panel.querySelector("#comment-input")||close).focus({preventScroll:true});
else toggle.focus({preventScroll:true});
}
toggle.onclick=()=>showDiscussion(panel.hidden);
close.onclick=()=>showDiscussion(false);
const escape=e=>{if(e.key==="Escape"&&!panel.hidden)showDiscussion(false)};
document.addEventListener("keydown",escape);
for(const id of ["like-video-btn","video-like-count","dislike-video-btn","video-dislike-count"])left.append(actions.querySelector("#"+id));
left.append(toggle);stage.append(left,wrap,right);
const stats=tvNode("div");stats.append(views," views");
description.className="short-description";
description.title=description.textContent;
description.tabIndex=0;
description.onclick=()=>description.classList.toggle("expanded");
description.onkeydown=e=>{if(e.key==="Enter")description.click()};
const details=tvNode("section");details.className="short-details";
details.append(heading,description,stats,actions);
for(const child of [...main.children])if(child!==panel)details.append(child);
main.prepend(controls,stage,details);
if(matchMedia("(max-width: 760px), (pointer: coarse)").matches){
player.muted=true;player.playsInline=true;player.setAttribute("webkit-playsinline","");
player.preload="auto";
if(!player.readyState&&player.paused)player.load();
requestAnimationFrame(()=>{if(stage.isConnected&&innerWidth<960)controls.scrollIntoView({block:"start"})});
}
const configure=list=>{
ids=list.includes(key)?list:[key,...list];
const i=ids.indexOf(key);
up.disabled=locked||i<=0;down.disabled=locked||i>=ids.length-1;
};
const saved=tvReadFeed();
if(Array.isArray(saved?.ids)&&saved.ids.includes(key)&&Date.now()-saved.at<3600000)configure(saved.ids);
else tvShortIds().then(list=>{if($("video-player")!==player||player.hidden)return;configure([key,...tvShuffleShorts(list.filter(id=>id!==key))]);tvRememberShorts(ids)}).catch(e=>console.warn("Shorts list",e));
player.addEventListener("playing",()=>tvSave("shortSeen",[...tvRead("shortSeen",[]).filter(id=>id!==key),key].slice(-2000)),{once:true});
let touch;
wrap.addEventListener("touchcancel",()=>{touch=null},{passive:true});
wrap.addEventListener("touchstart",e=>{touch=e.touches.length===1&&e.touches[0].clientY<wrap.getBoundingClientRect().bottom-42?e.touches[0]:null},{passive:true});
wrap.addEventListener("touchend",e=>{
if(!touch||wrap.querySelector(".tv-ad")||document.fullscreenElement||!e.changedTouches.length)return;
const end=e.changedTouches[0],dy=touch.clientY-end.clientY,dx=touch.clientX-end.clientX;
touch=null;if(Math.abs(dy)>65&&Math.abs(dy)>Math.abs(dx)*1.6)move(dy>0?1:-1);
},{passive:true});
let last=null,disposed=false,day=tvShortTime().day;
function tick(){
if(disposed)return;
const state=tvShortTime(),now=performance.now();
if(last!==null){
if(day===state.day)state.used+=Math.max(0,now-last);
day=state.day;
state.used=Math.min(600000,state.used);
tvSave("shortTime",state);
last=now;
}
const left=Math.ceil((600000-state.used)/1000);
time.textContent=left>0?Math.floor(left/60)+":"+String(left%60).padStart(2,"0")+" left":"10 minutes used · back at midnight";
if(left<=0){
last=null;player.pause();player.controls=false;
if(!locked){
locked=true;up.disabled=down.disabled=true;player.hidden=true;wrap.classList.add("short-locked");
if(player.src){player.tvDispose?.();player.removeAttribute("src");player.load()}
}
}else if(locked){if(!player.src){clearInterval(timer);void openVideo({},key);return}locked=false;player.hidden=false;player.controls=true;wrap.classList.remove("short-locked")}
}
const pause=()=>{tick();last=null};
player.addEventListener("play",tick);
player.addEventListener("playing",()=>{tick();if(!locked)last=performance.now()});
for(const name of ["waiting","pause","ended","seeking"])player.addEventListener(name,pause);
window.addEventListener("pagehide",pause);
const timer=setInterval(tick,500);tick();
tvWatchRelease=()=>{document.removeEventListener("keydown",escape);pause();disposed=true;clearInterval(timer);window.removeEventListener("pagehide",pause)};
}
function tvPremiere(v,key,token){
cleanupVideo();closeProfileMenu();
for(const id of ["app","channel-view","auth"])$(id).style.display="none";
$("video-view").style.display="block";
const host=tvNode("section"),clock=tvNode("strong"),messages=tvNode("div"),form=tvNode("form"),field=tvNode("input"),send=tvNode("button","Send");
host.className="tv-premiere";messages.className="premiere-chat";messages.setAttribute("role","log");
field.placeholder="Write in premiere chat";field.maxLength=400;field.required=true;
form.append(field,send);host.append(tvNode("h2",v.title),tvNode("p","Premieres "+new Date(v.scheduledAt).toLocaleString()),clock);
$("video-content").replaceChildren(host);
let stop=()=>{},disposed=false,monitor=()=>{};
if(!v.commentsDisabled&&!v.madeForKids){
host.append(tvNode("h3","Premiere chat"));
if(currentUser){
host.append(messages,form);
const path="liveChats/premiere_"+key;
stop=onValue(query(ref(db,path),limitToLast(60)),s=>{
messages.replaceChildren();
for(const m of Object.values(s.val()||{}))if(m&&!tvBlocked(m.uid))messages.append(tvNode("p",m.name+" · "+m.text));
messages.scrollTop=messages.scrollHeight;
},()=>{messages.textContent="Chat is unavailable.";send.disabled=true});
form.onsubmit=async e=>{
e.preventDefault();const text=field.value.trim();
if(!text||!currentUser||Date.now()>=v.scheduledAt)return;
send.disabled=true;
try{
await tvPostLimit("chat");
if(!disposed&&Date.now()<v.scheduledAt)await set(push(ref(db,path)),{uid:currentUser.uid,name:thovidForumName(),text,createdAt:Date.now()});
field.value="";
}catch(err){showMessage(err.message)}finally{send.disabled=false}
};
}else host.append(tvNode("p","Sign in to join the chat."));
}
function tick(){
const s=Math.ceil((v.scheduledAt-Date.now())/1000);
if(disposed||token!==videoPageToken||!host.isConnected||$("video-view").style.display==="none")return close();
if(s<=0){close();void openVideo({},key);return}
clock.textContent=[Math.floor(s/3600),Math.floor(s/60)%60,s%60].map(x=>String(x).padStart(2,"0")).join(":");
}
const timer=setInterval(tick,500);
monitor=onValue(ref(db,"videos/"+key),snapshot=>{
const fresh=snapshot.val();
if(disposed)return;
if(!fresh||fresh.terminated||fresh.banned||!fresh.premiere||fresh.ownerId!==v.ownerId||fresh.premiumOnly!==v.premiumOnly||fresh.commentsDisabled!==v.commentsDisabled||fresh.madeForKids!==v.madeForKids){
close();host.replaceChildren(tvNode("p","Premiere information changed."),tvButton("Check availability",()=>openVideo({},key)));return;
}
v.scheduledAt=fresh.scheduledAt||0;
host.querySelector("p").textContent="Premieres "+new Date(v.scheduledAt).toLocaleString();
tick();
},()=>{close();host.textContent="This premiere is unavailable."});
function close(){if(disposed)return;disposed=true;clearInterval(timer);stop();monitor()}
tvWatchRelease=close;tick();
}
function tvPremiereList(videos,channels,safe){
const host=$("tv-premieres");
clearTimeout(host.refresh);host.replaceChildren();
for(const [id,v] of Object.entries(videos).filter(([,v])=>v?.premiere&&v.scheduledAt>Date.now()&&!v.terminated&&!v.banned&&!v.private&&!["private","unlisted"].includes(v.visibility)&&!channelIsUnavailable(channels[v.channelId])&&!tvBlocked(v.ownerId)&&!(safe&&videoHasModerationWarning(v))).sort((a,b)=>a[1].scheduledAt-b[1].scheduledAt)){
if(!host.childElementCount){
host.append(tvNode("h2","Upcoming premieres"));
host.refresh=setTimeout(()=>{if(host.offsetWidth)loadVideos()},Math.min(2147483647,v.scheduledAt-Date.now()+250));
}
host.append(tvButton(v.title+" · "+new Date(v.scheduledAt).toLocaleString(),()=>openVideo(v,id)));
}
}
function tvTrailerChoices(channel,videos){
const select=$("tv-trailer");
select.replaceChildren(new Option("No trailer",""));
for(const [id,v] of Object.entries(videos)){
if(v&&v.channelId===currentChannelId&&v.ownerId===currentUser?.uid&&!v.banned&&!v.terminated&&!v.premiumOnly&&!v.private&&!["private","unlisted"].includes(v.visibility)&&!(v.scheduledAt>Date.now()))select.add(new Option(v.title,id));
}
select.value=channel.trailerId||"";
select.dataset.channel=currentChannelId;
}
function tvLoginDevice(){
const a=navigator.userAgent;
return (/Edg/.test(a)?"Edge":/Firefox/.test(a)?"Firefox":/Chrome/.test(a)?"Chrome":/Safari/.test(a)?"Safari":"Browser")+" · "+(/Android/.test(a)?"Android":/iPhone|iPad/.test(a)?"iOS":/Windows/.test(a)?"Windows":/CrOS/.test(a)?"ChromeOS":/Mac/.test(a)?"macOS":/Linux/.test(a)?"Linux":"Other");
}
async function tvRecordLogin(user){
const key="tv:login:"+user.uid,entry={time:Date.now(),device:tvLoginDevice()};
try{localStorage.setItem(key,JSON.stringify([entry,...JSON.parse(localStorage.getItem(key)||"[]")].slice(0,20)))}catch{}
try{
const token=await user.getIdToken();
await tvAccountLog(token,entry.device);
}catch(e){console.warn("Login saved on this device only",e.message)}
}
async function tvAccountLog(token,device){
for(const host of UPLOAD_SERVERS){
try{
const res=await fetch(host+"/account/logins",{method:"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},body:JSON.stringify({device}),signal:AbortSignal.timeout(6000)});
if(!res.ok)continue;
const data=await res.json();
if(Array.isArray(data.entries))return data.entries;
}catch{}
}
throw Error("Account history unavailable.");
}
async function tvLoginList(){
const user=currentUser,list=$("tv-logins");
if(!user)return;
function render(entries,where){
if(currentUser?.uid!==user.uid)return;
list.replaceChildren(tvNode("small",where));
for(const entry of entries)list.append(tvNode("li",new Date(entry.time).toLocaleString()+" · "+entry.device));
if(!entries.length)list.append(tvNode("p","New sign-ins will appear here."));
}
try{render(JSON.parse(localStorage.getItem("tv:login:"+user.uid)||"[]"),"This browser")}catch{}
try{render(await tvAccountLog(await user.getIdToken()),"Last 20 successful sign-ins across devices")}catch{}
}
async function tvPostLimit(kind){
if(!currentUser)throw Error("Sign in to post.");
const chat=kind==="chat",now=Date.now(),cap=chat?20:6,gap=chat?1000:3000;
const key="limit-"+(chat?"chat":"posts");
const add=times=>{
const recent=Object.values(times||{}).filter(t=>t>now-60000&&t<=now+60000);
if(recent.length>=cap||now-recent.at(-1)<gap)return;
return [...recent,now];
};
const next=add(tvRead(key));
const error=Error("Posting too quickly. Please wait before posting again.");
if(!next)throw error;
tvSave(key,next);
const result=await runTransaction(ref(db,"users/"+currentUser.uid+"/"+key),add,{applyLocally:false}).catch(e=>{
if(/permission.denied/i.test(e.code||e.message))return {committed:true};
throw e;
});
if(!result.committed)throw error;
}
function tvInstallFeatures(){
if(document.body.dataset.page==="index"){
let initialized=false,expiry;
onValue(ref(db,"siteContent/thovidAds"),snapshot=>{
clearTimeout(expiry);
const now=Date.now();
const active=Object.values(snapshot.val()||{}).filter(a=>a?.active&&a.expiresAt>now);
const refresh=()=>{if($("recommendations")&&Object.keys(tvCards||{}).length&&!document.body.classList.contains("category-page-active"))tvRefresh()};
const scheduleExpiry=()=>{
const next=Math.min(...active.map(a=>Number(a.expiresAt)).filter(t=>t>Date.now()));
if(Number.isFinite(next))expiry=setTimeout(()=>{refresh();scheduleExpiry()},Math.min(2147483647,next-Date.now()+50));
};
scheduleExpiry();
if(initialized)refresh();
initialized=true;
},()=>{});
}
const shorts=tvButton("▶ ThoVid Shorts",tvEnterShorts);
shorts.id="thovid-sidebar-shorts";shorts.className="thovid-sidebar-link";
$("thovid-sidebar-home").after(shorts);
const upcoming=tvNode("section");upcoming.id="tv-premieres";$("live-directory").after(upcoming);
const home=tvNode("button","Home");home.type="button";home.className="channel-tab active";home.dataset.channelTab="home";
const videosTab=document.querySelector('[data-channel-tab="videos"]');
videosTab.classList.remove("active");videosTab.before(home);
const tab=tvNode("button","ThoVid Shorts");tab.type="button";tab.className="channel-tab";tab.dataset.channelTab="shorts";
document.querySelector('[data-channel-tab="videos"]').after(tab);
const panel=tvNode("section");panel.id="channel-shorts-panel";panel.style.display="none";$("channel-videos-panel").after(panel);
const trailer=tvNode("fieldset"),select=tvNode("select");
select.id="tv-trailer";select.setAttribute("aria-label","Channel trailer");
trailer.append(tvNode("legend","Channel trailer"),select,tvButton("Save trailer",async()=>{
if(!currentChannelId||select.dataset.channel!==currentChannelId)throw Error("Reload this channel profile first.");
await update(ref(db,"channels/"+currentChannelId),{trailerId:select.value||null});
tvChannelCache.clear();showMessage("Channel trailer saved.");
}));
$("studio-profile-save").after(trailer);
const history=tvNode("details"),list=tvNode("ol");history.className="settings-group";list.id="tv-logins";
history.append(tvNode("summary","Account security · Login history"),list);
history.ontoggle=()=>{if(history.open)void tvLoginList();else list.replaceChildren()};
$("settings-view").querySelector(".settings-group").after(history);
const frame=$("game-frame"),expand=tvButton("Fullscreen",async()=>{
if(document.fullscreenElement)return document.exitFullscreen();
if(frame.requestFullscreen)return frame.requestFullscreen();
if(frame.webkitRequestFullscreen)return frame.webkitRequestFullscreen();
frame.classList.toggle("game-expanded");expand.classList.toggle("game-close");expand.textContent=frame.classList.contains("game-expanded")?"Exit fullscreen":"Fullscreen";
});
expand.id="game-fullscreen";frame.before(expand);
}

tvInit();tvTools();
if("serviceWorker" in navigator)navigator.serviceWorker.register("/media-cache.js").catch(()=>{});
