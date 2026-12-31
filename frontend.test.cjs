const assert=require("node:assert/strict"), fs=require("node:fs");
const code=fs.readFileSync(__dirname+"/thovid.js","utf8");
function part(a,b){
 const i=code.indexOf("function "+a+"("), j=code.indexOf(b,i);
 assert(i>=0&&j>i,a);return code.slice(i,j);
}
const src=part("trustedMediaId","function createPlayer")+part("banIsActive","function isAdminUser")+part("tvVisible","function channelIsUnavailable")+part("thovidReplaceEmails","async function createNotification")+part("parseVideoChapters","function createVideoChapters")+part("tvDaily","let tvToday");
const {trustedMediaId:id,tvVisible:visible,thovidReplaceEmails:clean,parseVideoChapters:chapters,tvDaily:daily}=Function("UPLOAD_SERVERS","tvDateKey",src+";return {trustedMediaId,tvVisible,thovidReplaceEmails,parseVideoChapters,tvDaily}")(["https://media.test"],()=>"2026-12-30");
assert.equal(id({videoUrl:"https://media.test/stream/test_1"}),"test_1");
assert.equal(id({videoUrl:"https://example.test/stream/test_1"}),"");
assert.equal(id({videoUrl:"https://["}),"");
assert.equal(id({driveFileId:"abc",videoUrl:"https://["}),"abc");
assert.equal(clean("example@example.test liked this","A"),"A liked this");
for(const v of [{private:true},{visibility:"unlisted"},{terminated:true},{banned:true},{scheduledAt:Date.now()+10000}])assert(!visible(v));
assert(visible({banned:true,ban:{expiresAt:1}}));
assert.deepEqual(chapters("0:40 End\n0:10 Start\n0:10 Repeat").map(x=>x.time),[0,10,40]);
const rows=[{id:"a"},{id:"b"}];assert.equal(daily(rows),daily(rows.reverse()));
console.log("Frontend checks passed");
