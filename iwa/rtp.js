"use strict";
(() => {
 const MAX=1200;
 class Packetizer {
  constructor(pt,rate){this.pt=pt;this.rate=rate;this.seq=crypto.getRandomValues(new Uint16Array(1))[0];this.ssrc=crypto.getRandomValues(new Uint32Array(1))[0];this.base=crypto.getRandomValues(new Uint32Array(1))[0]}
  packet(data,pts,mark,desc){const o=new Uint8Array(12+data.length+(desc===null?0:1)),v=new DataView(o.buffer);
   o[0]=128;o[1]=this.pt|(mark?128:0);v.setUint16(2,this.seq++&65535);v.setUint32(4,(this.base+Math.round(pts*this.rate/1e6))>>>0);v.setUint32(8,this.ssrc);
   if(desc!==null)o[12]=desc;o.set(data,desc===null?12:13);return o;}
  vp8(data,pts){const packets=[];for(let i=0;i<data.length;i+=MAX-13){let end=Math.min(i+MAX-13,data.length);packets.push(this.packet(data.subarray(i,end),pts,end===data.length,i===0?16:0))}return packets;}
 }
 function rtp(bytes){if(bytes.length<12||(bytes[0]&192)!==128)throw Error("bad RTP");let at=12+(bytes[0]&15)*4,end=bytes.length;
  const v=new DataView(bytes.buffer,bytes.byteOffset,bytes.byteLength);
  if(bytes[0]&16){if(at+4>end)throw Error("bad RTP extension");at+=4+v.getUint16(at+2)*4}
  if(bytes[0]&32)end-=bytes[end-1];if(at>=end)throw Error("bad RTP length");
  return {seq:v.getUint16(2),ts:v.getUint32(4),ssrc:v.getUint32(8),marker:!!(bytes[1]&128),pt:bytes[1]&127,payload:bytes.subarray(at,end)};}
 class VP8Assembler{
  constructor(){this.clear();}
  clear(){this.parts=[];this.size=0;this.next=-1;this.ts=-1;this.pts=0;}
  push(packet,pts){let p=rtp(packet),b=p.payload,at=1;
   if(p.pt!==96||!b.length)return null;
   let start=(b[0]&16)!==0&&(b[0]&15)===0;
   if(b[0]&128){if(at>=b.length)return null;let x=b[at++];if(x&128){if(at>=b.length)return null;at+=(b[at]&128)?2:1;}if(x&64)at++;if(x&48)at++;}
   if(at>=b.length)return null;
   if(start){this.clear();this.ts=p.ts;this.next=p.seq;this.pts=pts;}
   if(this.next!==p.seq||this.ts!==p.ts){this.clear();return null}
   this.next=(p.seq+1)&65535;this.parts.push(b.subarray(at));this.size+=b.length-at;
   if(this.size>2e6){this.clear();return null}if(!p.marker)return null;
   const data=new Uint8Array(this.size);let i=0;for(let part of this.parts){data.set(part,i);i+=part.length}
   const f={data,pts:this.pts,key:(data[0]&1)===0};this.clear();return f;}
 }
 function outgoing(kind,pts,data){let b=new Uint8Array(11+data.length),v=new DataView(b.buffer);v.setUint8(0,kind);v.setBigInt64(1,BigInt(Math.max(0,Math.round(pts))));v.setUint16(9,data.length);b.set(data,11);return b}
 class IncomingParser {
  constructor(callback){this.bytes=new Uint8Array(0);this.callback=callback}
  push(chunk){let b=new Uint8Array(this.bytes.length+chunk.length);b.set(this.bytes);b.set(chunk,this.bytes.length);let at=0,v=new DataView(b.buffer);
   while(b.length-at>=13){let kind=v.getUint8(at),pts=Number(v.getBigInt64(at+1)),k=v.getUint16(at+9),n=v.getUint16(at+11);if(kind>1||k<1||k>150||n<12||n>1200||pts<0)throw Error("invalid gateway message");if(b.length-at<13+k+n)break;
    this.callback(kind,pts,new TextDecoder().decode(b.subarray(at+13,at+13+k)),b.slice(at+13+k,at+13+k+n));at+=13+k+n;}
   this.bytes=b.slice(at);if(this.bytes.length>2000)throw Error("invalid frame buffer");
  }
 }
 const api={Packetizer,rtp,VP8Assembler,outgoing,IncomingParser};if(typeof module!=="undefined")module.exports=api;else globalThis.RTP=api;
})();
