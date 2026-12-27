// Save completed small public MP4s only. Never fetch extra bytes to fill the cache.
// Larger videos, premium playback and nonzero starts use normal HTTP range caching.
const storeName="thovid-public-mp4-v1",maxBytes=12*1024*1024;
const hosts=new Set(["thovid-server","thoserver-2","thovidserver-3","thovidserver4","thovidserver5","thovidserver6","thovidsevrer7","thovidsever8","thovidserver9"].map(name=>name+".onrender.com"));
self.addEventListener("activate",event=>event.waitUntil(self.clients.claim()));
self.addEventListener("fetch",event=>{
const r=event.request,url=new URL(r.url);
if(r.method!=="GET"||r.mode!=="cors"||url.protocol!=="https:"||!hosts.has(url.hostname)||url.search||!/^\/stream\/[\w-]+$/.test(url.pathname)||r.headers.has("authorization")||r.headers.has("if-range")||["reload","no-store"].includes(r.cache))return;
const requested=r.headers.get("range"),match=requested?.match(/^bytes=(\d+)-(\d*)$/i);
if(requested&&!match)return;
let finish;
event.waitUntil(new Promise(resolve=>{finish=resolve}));
event.respondWith(serve(r,match,finish).catch(error=>{finish();throw error}));
});
async function serve(request,match,finish){
let cache;
try{
cache=await caches.open(storeName);
const hit=await cache.match(request.url);
if(hit&&Number(hit.headers.get("x-expires"))>Date.now()){
const bytes=await hit.blob(),start=Number(match?.[1]||0),end=Math.min(bytes.size-1,match?.[2]?Number(match[2]):bytes.size-1);
if(start<=end){
const headers={"Content-Type":"video/mp4","Accept-Ranges":"bytes","Content-Length":String(end-start+1)};
if(match)headers["Content-Range"]="bytes "+start+"-"+end+"/"+bytes.size;
finish();
return new Response(bytes.slice(start,end+1),{status:match?206:200,headers});
}
}
}catch{}
const response=await fetch(request),size=Number(response.headers.get("Content-Length"));
if(!cache||!/\bpublic\b/i.test(response.headers.get("Cache-Control")||"")||!/\bimmutable\b/i.test(response.headers.get("Cache-Control")||"")||!response.headers.get("Content-Type")?.startsWith("video/mp4")||!(size>0&&size<=maxBytes)||!(response.status===200||response.status===206&&response.headers.get("Content-Range")==="bytes 0-"+(size-1)+"/"+size)||!response.body){
finish();return response;
}
const reader=response.body.getReader(),parts=[];
let count=0;
const body=new ReadableStream({
async pull(controller){
try{
const {done,value}=await reader.read();
if(!done){controller.enqueue(value);count+=value.length;if(count<=size)parts.push(value);return}
controller.close();
if(count===size){
await cache.put(request.url,new Response(new Blob(parts),{headers:{"X-Expires":String(Date.now()+86400000)}}));
const keys=await cache.keys();
for(const key of keys.slice(0,Math.max(0,keys.length-6)))await cache.delete(key);
}
}catch(e){try{controller.error(e)}catch{}}
finish();
},
cancel(reason){finish();return reader.cancel(reason)}
});
return new Response(body,{status:response.status,headers:response.headers});
}
