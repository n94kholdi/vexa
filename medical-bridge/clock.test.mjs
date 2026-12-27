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
 const bridge=stream('',()=>{queueMicrotask(()=>ws.onopen());return ws;},console.log);
 let samples=0;
 await page.exposeFunction('__medicalPCM',(id,n,data)=>{
    bridge.feed(id,unpack(n,data)); samples+=n;
 });
 await page.addScriptTag({content:'window.feed=(index,pcm,gap,sequence)=>{const w=window;'+callback+'}'});
 await page.addScriptTag({path:'/app/browser-utils.global.js'});
 await page.evaluate(installMixer);
 const result=await page.evaluate(async()=>{
    const source=new AudioContext({sampleRate:16000,sinkId:{type:'none'},latencyHint:'playback'});
    await source.resume();
    const gains=[];
    for (const freq of [300,600,900]){
      const dst=source.createMediaStreamDestination();
      const osc=source.createOscillator(), gain=source.createGain();
      osc.frequency.value=freq; gain.gain.value=0;
      osc.connect(gain); gain.connect(dst); osc.start();
      const el=document.createElement('audio');
      el.srcObject=dst.stream; el.muted=true; document.body.append(el); await el.play();
      gains.push(gain);
    }
    const mixer=window.__medicalCapture({onAudio:window.feed});
    await mixer.start();
    const start=performance.now();
    const t=source.currentTime+.5;
    for(let i=0;i<3;i++) {
      gains[i].gain.setValueAtTime(.15,t+i*5);
      gains[i].gain.setValueAtTime(0,t+i*5+4);
    }
    await new Promise(resolve=>setTimeout(resolve,15700));
    const tracks=mixer.streamCount();
    await mixer.stop();
    await source.close();
    return {tracks,elapsed:(performance.now()-start)/1000};
 });
 await bridge.stop();
 const pcm=Int16Array.from(chunks.flatMap(c=>Array.from(c)));
 const bursts=[];
 for(let i=0;i+800<=pcm.length;i+=800) {
   const frame=pcm.subarray(i,i+800);
   if(!frame.some(x=>Math.abs(x)>500)) continue;
   if(!bursts.length || i-bursts.at(-1).end>1600) bursts.push({begin:i});
   bursts.at(-1).end=i+800;
 }
 const lengths=bursts.map(x=>(x.end-x.begin)/16000);
 console.log({...result,capturedPerTrack:samples/48000, lengths,output:pcm.length/16000});
 assert.equal(result.tracks,3);
 assert.ok(Math.abs(samples/48000-result.elapsed)<.6);
 assert.equal(lengths.length,3);
 assert.ok(lengths.every(t=>Math.abs(t-4)<.2));
 assert.ok(Math.abs(pcm.length/16000-15.3)<.5);
} finally {await browser.close()}
