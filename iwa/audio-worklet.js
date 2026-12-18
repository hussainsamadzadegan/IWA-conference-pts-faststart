class CapturePCM extends AudioWorkletProcessor {
 constructor(){super();this.a=new Float32Array(320);this.i=0;this.phase=0;}
 process(inputs,outputs){let channel=inputs[0]?.[0];if(channel){for(let i=0;i<channel.length;i++){this.phase+=16000;if(this.phase>=sampleRate){this.phase-=sampleRate;this.a[this.i++]=channel[i];if(this.i===320){this.port.postMessage(this.a);this.a=new Float32Array(320);this.i=0}}}}return true}
}
registerProcessor("capture-pcm",CapturePCM);
