import {chromium} from '../../modules/join/node_modules/playwright/index.mjs';
import {installMixer} from './dist/medical.mjs';
import assert from 'node:assert/strict';
const browser=await chromium.launch();
try {
 for (const allow of ['medical-pcm',"'none'"]) {
  const page=await browser.newPage();
  const csp="require-trusted-types-for 'script'; trusted-types "+allow+"; worker-src blob:";
  await page.route('https://localhost/**',r=>r.fulfill({contentType:'text/html',headers:{'Content-Security-Policy':csp},body:'<html></html>'}));
  await page.goto('https://localhost/test');
  await page.evaluate(installMixer);
  const out=await page.evaluate(async()=>{
    const track=new MediaStreamTrackGenerator({kind:'audio'});
    const el=document.createElement('audio');
    el.srcObject=new MediaStream([track]);
    el.muted=true;
    document.body.append(el);
    let fallback=false, n=0, signal=false;
    const mixer=window.__medicalCapture({onAudio(id,block,gap){
      if(gap<0){fallback=true;return;}
      n+=block.length;
      signal ||= block.some(x=>x>.1);
    }});
    mixer.start();
    const writer=track.writable.getWriter();
    for(let i=0;i<100;i++){
      const frame=new AudioData({format:'f32',numberOfChannels:1,numberOfFrames:480,sampleRate:48000,timestamp:i*10000,data:new Float32Array(480).fill(.25)});
      await writer.write(frame);
      frame.close();
      if(i%10===0)await new Promise(r=>setTimeout(r,15));
    }
    await new Promise(r=>setTimeout(r,600));
    await mixer.stop();
    await writer.close();
    return {fallback,n,signal};
  });
  console.log(allow,out);
  assert.equal(out.n,16000);
  assert.ok(out.signal);
  assert.equal(out.fallback,allow==="'none'");
  await page.close();
 }
} finally {await browser.close();}
