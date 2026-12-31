// Retire public MP4 caching and discard its old entries on activation.
self.addEventListener("install",event=>event.waitUntil(self.skipWaiting()));
self.addEventListener("activate",event=>event.waitUntil((async()=>{
 await caches.delete("thovid-public-mp4-v1");
 await self.clients.claim();
})()));
