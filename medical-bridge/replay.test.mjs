import {chromium} from '../../modules/join/node_modules/playwright/index.mjs';
import fs from 'node:fs';
import {installMixer,stream,unpack} from './dist/medical.mjs';
import assert from 'node:assert/strict';
const callback=fs.readFileSync('./dist/capture-bridge.js','utf8').split('\n').find(line=>line.includes('if (w.__medicalPCM)'));
const browser=await chromium.launch({args:['--autoplay-policy=no-user-gesture-required']});
try {
 const page=await browser.newPage();
 await page.route('https://localhost/**',r=>r.fulfill({contentType:'text/html',body:'<html></html>'}));
 await page.goto('https://localhost/test');
 const chunks=[];
 const ws={readyState:1,bufferedAmount:0,send(value){
   if(typeof value !== 'string') chunks.push(value);
   else if(JSON.parse(value).type==='start') queueMicrotask(()=>ws.onmessage({data:'{"type":"started"}'}));
 }};
 const bridge=stream('',()=>{queueMicrotask(()=>ws.onopen());return ws;},()=>{});
 let samples=0;
 await page.exposeFunction('__medicalPCM',(id,n,data)=>{
    bridge.feed(id,unpack(n,data)); samples+=n;
 });
 await page.addScriptTag({content:'window.feed=(index,pcm,gap,sequence)=>{const w=window;'+callback+'}'});
 await page.evaluate(installMixer);
 const original=fs.readFileSync(0);
 await page.evaluate(async base64=>{
   const bytes=Uint8Array.from(atob(base64),c=>c.charCodeAt(0));
   const src=new Int16Array(bytes.buffer);
   const track=new MediaStreamTrackGenerator({kind:'audio'});
   const el=document.createElement('audio');
   el.srcObject=new MediaStream([track]);
   el.muted=true;
   document.body.append(el);
   const mixer=window.__medicalCapture({onAudio:window.feed});
   mixer.start();
   const writer=track.writable.getWriter();
   for(let i=0;i<src.length;i+=240){
     const data=new Float32Array(480);
     for(let j=0;j<data.length;j++) data[j]=src[i+(j>>1)]/32768;
     const frame=new AudioData({format:'f32',numberOfChannels:1,numberOfFrames:480,sampleRate:48000,timestamp:i/24000*1e6,data});
     await writer.write(frame);
     frame.close();
     if(i%2400===0) await new Promise(resolve=>setTimeout(resolve,12));
   }
   await new Promise(resolve=>setTimeout(resolve,800));
   await mixer.stop();
   await writer.close();
 },original.toString('base64'));
 await bridge.stop();
 const bytes=Buffer.concat(chunks.map(a=>Buffer.from(a.buffer)));
 const actual=new Int16Array(bytes.buffer,bytes.byteOffset,bytes.length/2);
 const input=new Int16Array(original.buffer,original.byteOffset,original.length/2);
 // Reference convolution for the 48 -> 16 kHz low-pass filter and its group delay.
 const coeff=Array.from({length:63},(_,k)=>{
   const x=(k-31)*Math.PI;
   return (x===0?.3:Math.sin(.3*x)/x)*Math.sin(Math.PI*k/62)**2;
 });
 const gain=coeff.reduce((a,b)=>a+b);
 let min=1, maxError=0;
 for(let s=0;s<90;s++) {
   let xy=0,xx=0,yy=0;
   for(let i=s*16000;i<(s+1)*16000;i++) {
     let x=0;
     for(let k=0;k<63;k++) x+=coeff[k]*(input[Math.floor((3*i+2-k)/2)]||0);
     x=Math.round(Math.max(-1,Math.min(1,x/gain/32768))*32767);
     const y=actual[i];
     maxError=Math.max(maxError,Math.abs(x-y));
     xy+=x*y;xx+=x*x;yy+=y*y;
   }
   if(xx>1e6) min=Math.min(min,xy/Math.sqrt(xx*yy));
 }
 console.log({seconds:samples/16000,output:actual.length/16000,min,maxError});
 assert.equal(samples,90*16000);assert.equal(actual.length,samples);assert.ok(min>.999);assert.ok(maxError<=1);
} finally {await browser.close()}
