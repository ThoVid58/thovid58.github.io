// Only static runtime/model files are downloaded. PCM stays inside this worker.
self.onmessage=async({data:audio})=>{
try{
const {pipeline,env}=await import("https://cdn.jsdelivr.net/npm/@huggingface/transformers@3.7.6/dist/transformers.min.js");
env.allowLocalModels=false;
env.backends.onnx.wasm.numThreads=1;
const transcribe=await pipeline("automatic-speech-recognition","Xenova/whisper-tiny.en",{
device:"wasm",dtype:"q8",progress_callback:p=>{
if(p.status==="progress")postMessage({status:"Loading English speech model · "+Math.floor(p.progress)+"%"});
}});
const cues=[];
for(let start=0;start<audio.length;start+=480000){
postMessage({status:"Generating captions on this device · "+Math.floor(100*start/audio.length)+"%"});
const end=Math.min(audio.length,start+480000);
const result=await transcribe(audio.subarray(start,end),{return_timestamps:true});
for(const chunk of result.chunks||[]){
const from=Math.max(start/16000,start/16000+(chunk.timestamp?.[0]||0));
const to=Math.min(end/16000,start/16000+(chunk.timestamp?.[1]??30));
const line=chunk.text.trim();
if(line&&from<to)cues.push([from,to,line]);
}
}
if(!cues.length)throw Error("No speech detected.");
postMessage({cues});
}catch(error){postMessage({error:error.message||"Speech recognition failed."});}
};
