const assert=require("node:assert/strict");const R=require("../iwa/rtp.js");
const vp=new R.Packetizer(96,90000),data=new Uint8Array(3000);data[0]=0;for(let i=1;i<data.length;i++)data[i]=i%255;
const parts=vp.vp8(data,123456),a=new R.VP8Assembler();let f;
for(const p of parts){let r=a.push(p,123456);if(r)f=r}
assert.deepEqual(f.data,data);assert.equal(f.pts,123456);assert.equal(f.key,true);
a.push(parts[0],10);assert.equal(a.push(parts[2],10),null);
let packet=R.outgoing(0,999,parts[0]);assert.equal(new DataView(packet.buffer).getBigInt64(1),999n);
let key=new TextEncoder().encode("identity|Desktop"),incoming=new Uint8Array(13+key.length+parts[0].length),v=new DataView(incoming.buffer);v.setUint8(0,0);v.setBigInt64(1,999n);v.setUint16(9,key.length);v.setUint16(11,parts[0].length);incoming.set(key,13);incoming.set(parts[0],13+key.length);
let events=[];let parser=new R.IncomingParser((...args)=>events.push(args));for(let i=0;i<incoming.length;i+=7)parser.push(incoming.subarray(i,i+7));
assert.equal(events.length,1);assert.equal(events[0][1],999);assert.deepEqual(events[0][3],parts[0]);
console.log("PASS: VP8 RTP fragments, loss handling, TCP split frames, PTS exact");
