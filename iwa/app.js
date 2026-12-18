"use strict";
const $=id=>document.getElementById(id);
let session=null;
const joinForm=$("joinForm"),preview=$("preview");
function status(s){$("status").textContent=s}
function detail(s){$("details").textContent=s}
function concat(parts){let a=new Uint8Array(parts.reduce((n,p)=>n+p.length,0)),at=0;for(let p of parts){a.set(p,at);at+=p.length}return a}
function now(s){return Math.max(0,Math.round((performance.now()-s.epoch)*1000))}
async function transport(s,room,name,host){
 const parser=new RTP.IncomingParser((kind,pts,key,rtp)=>receive(s,kind,pts,key,rtp));
 if(typeof TCPSocket!=="undefined"&&location.protocol==="isolated-app:"){
   const [addr,port]=host.split(":");const sock=new TCPSocket(addr,Number(port));s.socket=sock;
   const {readable,writable}=await sock.opened;const reader=readable.getReader(),writer=writable.getWriter();
   s.reader=reader;s.writer=writer;
   let enc=new TextEncoder(),r=enc.encode(room),n=enc.encode(name);
   await writer.write(concat([enc.encode("KCF1"),new Uint8Array([r.length]),r,new Uint8Array([n.length]),n]));
   let ack=await reader.read();if(ack.done||ack.value[0]!==1)throw Error("Gateway rejected join; inspect server log");
   if(ack.value.length>1)parser.push(ack.value.subarray(1));
   s.send=async data=>writer.write(data);
   s.receive=async()=>{while(session===s){let {value,done}=await reader.read();if(done)throw Error("Gateway disconnected");parser.push(value)}};
 }else{
   const q=new URLSearchParams({room,name}),res=await fetch("/api/join?"+q,{method:"POST"});if(!res.ok)throw Error(await res.text());s.id=await res.text();
   const id=encodeURIComponent(s.id);
   s.send=async data=>{let r=await fetch("/api/send?id="+id,{method:"POST",body:data,headers:{"Content-Type":"application/octet-stream"},signal:s.abort.signal});if(!r.ok)throw Error(await r.text())};
   s.receive=async()=>{while(session===s){let r=await fetch("/api/poll?id="+id,{signal:s.abort.signal});if(!r.ok)throw Error(await r.text());parser.push(new Uint8Array(await r.arrayBuffer()))}};
 }
}
function queue(s,kind,pts,data){if(session!==s)return;if(s.q.length>512){s.q.splice(0,128);s.forceKey=true}s.q.push(RTP.outgoing(kind,pts,data))}
async function sendLoop(s){while(session===s){if(!s.q.length){await new Promise(r=>setTimeout(r,10));continue}await s.send(concat(s.q.splice(0,96)))}}
function peer(s,key){let p=s.peers.get(key);if(p)return p;
 const tile=document.createElement("article"),canvas=document.createElement("canvas"),label=document.createElement("span");label.textContent=key.split("|").slice(1).join("|")||key;tile.append(canvas,label);$("grid").append(tile);
 p={tile,canvas,assembler:new RTP.VP8Assembler(),needsKey:true,anchorPts:null,anchorTime:0,last:performance.now(),nextAudio:0,pendingVideo:0};s.peers.set(key,p);
 p.decoder=new VideoDecoder({output:frame=>{
  if(session!==s||p.pendingVideo>=16){frame.close();return;}
  let due=mapped(s,p,frame.timestamp);p.pendingVideo++;
  setTimeout(()=>{try{if(session===s&&p.tile.isConnected){canvas.width=frame.displayWidth;canvas.height=frame.displayHeight;canvas.getContext("2d").drawImage(frame,0,0)}}finally{frame.close();p.pendingVideo--}},Math.max(0,(due-s.audio.currentTime)*1000));
 },error:e=>{p.needsKey=true;detail("Decoder: "+e.message)}});
 p.decoder.configure({codec:"vp8",optimizeForLatency:true});return p;
}
function mapped(s,p,pts){
 let now=s.audio.currentTime;
 if(p.anchorPts===null){p.anchorPts=pts;p.anchorTime=now+.32}
 let at=p.anchorTime+(pts-p.anchorPts)/1e6;
 if(at<now-.2||at>now+.7){p.anchorPts=pts;p.anchorTime=now+.32;at=p.anchorTime;p.nextAudio=0}
 return at;
}
function receive(s,kind,pts,key,bytes){if(session!==s)return;const p=peer(s,key);p.last=performance.now();s.received++;
 try{if(kind===0){let f=p.assembler.push(bytes,pts);if(!f)return;if(p.needsKey&&!f.key)return;if(p.decoder.state!=="configured")return;if(p.decoder.decodeQueueSize>8&&!f.key){p.needsKey=true;return}p.needsKey=false;
   p.decoder.decode(new EncodedVideoChunk({type:f.key?"key":"delta",timestamp:f.pts,data:f.data}));}
 else{let packet=RTP.rtp(bytes);if(packet.pt!==97||packet.payload.length%2)return;let audio=s.audio;if(!audio)return;
   let samples=packet.payload.length/2,buf=audio.createBuffer(1,samples,16000),dst=buf.getChannelData(0),v=new DataView(packet.payload.buffer,packet.payload.byteOffset,packet.payload.byteLength);
   for(let i=0;i<samples;i++)dst[i]=v.getInt16(i*2)/32768;
   let at=mapped(s,p,pts);
   if(Math.abs(at-p.nextAudio)<.003)at=p.nextAudio;at=Math.max(at,audio.currentTime+.005,p.nextAudio);
   if(at>audio.currentTime+.7)return;let src=audio.createBufferSource();src.buffer=buf;src.connect(audio.destination);src.start(at);p.nextAudio=at+samples/16000;
 }}
 catch(e){detail("Receive: "+e.message)}
}
async function start(s){
 const stream=await navigator.mediaDevices.getUserMedia({video:{width:{ideal:640},height:{ideal:480},frameRate:{ideal:15,max:20}},audio:{echoCancellation:true,noiseSuppression:true,channelCount:1}});
 if(session!==s){stream.getTracks().forEach(t=>t.stop());return}s.stream=stream;stream.getVideoTracks().forEach(t=>t.enabled=$("camera").checked);stream.getAudioTracks().forEach(t=>t.enabled=$("mic").checked);preview.srcObject=stream;await preview.play();
 s.audio=new AudioContext();await s.audio.resume();await s.audio.audioWorklet.addModule("/audio-worklet.js");
 const input=s.audio.createMediaStreamSource(stream),work=new AudioWorkletNode(s.audio,"capture-pcm"),mute=s.audio.createGain();mute.gain.value=0;input.connect(work);work.connect(mute).connect(s.audio.destination);
 s.vp=new RTP.Packetizer(96,90000);s.ap=new RTP.Packetizer(97,16000);let seqPts=null;
 work.port.onmessage=e=>{if(session!==s)return;let samples=e.data;if(seqPts===null)seqPts=now(s)-20000;let pts=Math.max(0,seqPts);seqPts+=20000;if(!$("mic").checked)return;
  let b=new Uint8Array(samples.length*2),v=new DataView(b.buffer);for(let i=0;i<samples.length;i++)v.setInt16(i*2,Math.max(-32768,Math.min(32767,Math.round(samples[i]*32767))));
  queue(s,1,pts,s.ap.packet(b,pts,false,null));};
 const config={codec:"vp8",width:640,height:480,bitrate:520000,framerate:15,latencyMode:"realtime"};
 const support=await VideoEncoder.isConfigSupported(config);if(!support.supported)throw Error("VP8 encoder unavailable");
 const capture=document.createElement("canvas");capture.width=640;capture.height=480;let ctx=capture.getContext("2d"),last=-Infinity;
 s.encoder=new VideoEncoder({output:chunk=>{if(session!==s)return;let b=new Uint8Array(chunk.byteLength);chunk.copyTo(b);for(let p of s.vp.vp8(b,chunk.timestamp))queue(s,0,chunk.timestamp,p)},error:e=>fail(s,e)});
 s.encoder.configure(config);
 // Sample the latest camera image on a 15 Hz media clock. Callback jitter
 // must not change RTP spacing. Skip expired ticks instead of sending a burst.
 const period=1e6/15, first=now(s);let tick=0;
 function frame(){
   if(session!==s)return;
   const elapsed=now(s)-first;
   tick=Math.max(tick,Math.floor(elapsed/period));
   const pts=Math.round(first+tick*period);
   if($("camera").checked&&preview.readyState>=2&&s.encoder.encodeQueueSize<3){
     ctx.drawImage(preview,0,0,640,480);
     const f=new VideoFrame(capture,{timestamp:pts});
     const key=s.forceKey||pts-last>=1000000;s.forceKey=false;if(key)last=pts;
     try{s.encoder.encode(f,{keyFrame:key})}finally{f.close()}
   }
   tick++;
   s.frame=setTimeout(frame,Math.max(1,(first+tick*period-now(s))/1000));
 }
 frame();
}
function fail(s,e){if(session===s){detail(e.message||String(e));leave(s);status("Error")}}
async function leave(s=session){if(!s||session!==s)return;session=null;s.abort.abort();clearInterval(s.timer);if(s.frame!==undefined)clearTimeout(s.frame);s.stream?.getTracks().forEach(t=>t.stop());preview.srcObject=null;
 try{s.encoder?.close()}catch{}for(let p of s.peers.values()){try{p.decoder.close()}catch{}p.tile.remove()}s.audio?.close();
 if(s.id)fetch("/api/leave?id="+encodeURIComponent(s.id),{method:"POST"}).catch(()=>{});try{s.reader?.cancel();s.writer?.abort();s.socket?.close()}catch{}
 $("join").disabled=false;$("leave").disabled=true;status("Left room");
}
joinForm.addEventListener("submit",async e=>{e.preventDefault();if(session)return;let s={epoch:performance.now(),peers:new Map(),q:[],abort:new AbortController(),received:0,forceKey:true};session=s;
 $("join").disabled=true;$("leave").disabled=false;status("Joining…");detail("");
 try{let room=$("room").value.trim(),name=$("name").value.trim();if(!/^[A-Za-z0-9_-]{1,32}$/.test(room)||!/^[A-Za-z0-9 _.-]{1,32}$/.test(name))throw Error("Room/name must use ASCII letters, numbers and allowed punctuation");
  await transport(s,room,name,$("host").value.trim());if(session!==s)return;await start(s);if(session!==s)return;status("In "+room);
  sendLoop(s).catch(e=>fail(s,e));s.receive().catch(e=>fail(s,e));
  s.timer=setInterval(()=>{if(session!==s)return;for(let [k,p] of s.peers)if(performance.now()-p.last>15000){p.decoder.close();p.tile.remove();s.peers.delete(k)}detail("Remote participants: "+s.peers.size+" · RTP received: "+s.received)},1500);
 }catch(e){fail(s,e)}
});
$("camera").onchange=()=>{if(session?.stream){session.stream.getVideoTracks().forEach(t=>t.enabled=$("camera").checked);session.forceKey=true}};
$("mic").onchange=()=>{session?.stream?.getAudioTracks().forEach(t=>t.enabled=$("mic").checked)};
$("leave").onclick=()=>leave();window.addEventListener("pagehide",()=>leave());
