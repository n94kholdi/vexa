// Run from the bot service directory in an offline, disposable container, as non-root.
import {chromium} from '../../modules/join/node_modules/playwright/index.mjs';
import {execFileSync,spawn} from 'node:child_process';
import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
import {installMixer} from './dist/medical.mjs';
const run=(cmd,...args)=>execFileSync(cmd,args,{encoding:'utf8'});
const rate=16000;
const fmt=['--raw','--format=s16le','--rate=16000','--channels=1'];
const monitors=[], browsers=[];
function power(samples,f) {
  return Math.hypot(...[Math.sin,Math.cos].map(fn=>samples.reduce((a,v,j)=>a+v*fn(2*Math.PI*f*j/rate),0)))/samples.length;
}
async function prepare(name,f) {
  run('pactl','load-module','module-null-sink','sink_name='+name,'rate=16000','channels=1');
  const browser=await chromium.launch({env:{...process.env,PULSE_SINK:name},ignoreDefaultArgs:['--mute-audio'],
     args:['--autoplay-policy=no-user-gesture-required']});
  browsers.push(browser);
  const page=await browser.newPage();
  await page.route('https://localhost/**',r=>r.fulfill({contentType:'text/html',body:'<html></html>'}));
  await page.goto('https://localhost/test');
  await page.evaluate(installMixer);
  const data=[];
  const p=spawn('parec',['-d',name+'.monitor','--latency-msec=20',...fmt]);
  p.stdout.on('data',b=>data.push(b));
  monitors.push(p);
  return async()=>{
    const result=await page.evaluate(async f=>{
      const ctx=new AudioContext({sampleRate:48000});
      const dst=ctx.createMediaStreamDestination();
      const el=document.createElement('audio');
      el.srcObject=dst.stream;
      el.muted=true;
      document.body.append(el);
      let delivered=0,dropped=0;
      const mixer=window.__medicalCapture({onAudio(id,block){
        // Drop decoded primary blocks only. The audio output path remains connected.
        if (ctx.currentTime>=1.5 && ctx.currentTime<2.5) dropped+=block.length;
        else delivered+=block.length;
      }});
      mixer.start();
      const osc=ctx.createOscillator(), gain=ctx.createGain();
      osc.frequency.value=f;
      gain.gain.value=.25;
      osc.connect(gain);gain.connect(ctx.destination);gain.connect(dst);
      await ctx.resume();
      const end=new Promise(r=>osc.onended=r);
      osc.start(ctx.currentTime+.2);osc.stop(ctx.currentTime+4.2);
      await end;
      await new Promise(r=>setTimeout(r,350));
      await mixer.stop();
      await ctx.close();
      return {delivered,dropped};
    },f);
    await delay(400);
    const buf=Buffer.concat(data);
    const x=new Int16Array(buf.buffer,buf.byteOffset,buf.length/2);
    const start=x.findIndex(v=>Math.abs(v)>500);
    const span=x.findLastIndex(v=>Math.abs(v)>500)-start+1;
    const middle=x.slice(start+rate*1.5,start+rate*2.5);
    const own=Math.round(power(middle,f)), other=Math.round(power(middle,f===430?830:430));
    console.log({name,span,own,other,...result});
    assert.ok(start>=0 && span>3.7*rate && middle.length===rate);
    assert.ok(result.dropped>8000 && result.delivered>20000);
    assert.ok(own>1500 && other<80);
  };
}
run('pulseaudio','--start','--exit-idle-time=-1');
try {
 const a=await prepare('one',430),b=await prepare('two',830);
 await delay(2400);
 await Promise.all([a(),b()]);
} finally {
 for(const p of monitors)p.kill();
 await Promise.all(browsers.map(b=>b.close()));
 run('pulseaudio','-k');
}
