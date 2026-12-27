import {chromium} from '../../modules/join/node_modules/playwright/index.mjs';
import fs from 'node:fs';
import {stream,unpack} from './dist/medical.mjs';
import assert from 'node:assert/strict';
const source = fs.readFileSync('./dist/capture-bridge.js','utf8');
const callback = source.split('\n').find(line=>line.includes('if (w.__medicalPCM)'));
assert.ok(callback);
const browser = await chromium.launch({args:['--autoplay-policy=no-user-gesture-required']});
try {
 const page = await browser.newPage();
 let samples=0, blocks=0;
 const ws={readyState:1,bufferedAmount:0, send(value) {
   if(typeof value !== 'string') samples += value.length;
 }};
 const bridge=stream('',()=>ws,()=>{});
 await page.exposeFunction('__medicalPCM',(id,n,data)=>{
    bridge.feed(id,unpack(n,data));
    if(++blocks===1) ws.onmessage({data:'{"type":"started"}'});
 });
 await page.addScriptTag({content:'window.feed=(index,pcm,gap,sequence)=>{const w=window;'+callback+'}'});
 const start=performance.now();
 await page.evaluate(()=>{
    const a=Float32Array.from({length:4096},(_,i)=>.3*Math.sin(i/15));
    const b=new Float32Array(4096);
    for(let i=0;i<320;i++) {window.feed(0,a);window.feed(1,b);window.feed(2,a)}
 });
 while(blocks<960 && performance.now()-start<60000) await new Promise(resolve=>setTimeout(resolve,50));
 const duration=performance.now()-start;
 await bridge.stop();
 console.log({blocks,samples,elapsed:duration/1000});
 assert.equal(blocks,960); assert.equal(samples,1310720); assert.ok(duration<60000);
} finally { await browser.close(); }
