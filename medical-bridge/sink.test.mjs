import {execFileSync,spawn} from 'node:child_process';
import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
const run=(cmd,...args)=>execFileSync(cmd,args,{encoding:'utf8'});
// Only run in an ephemeral, network-disabled test container, without host mounts.
run('pulseaudio','--start','--exit-idle-time=-1');
const rate=16000;
const fmt=['--raw','--format=s16le','--rate=16000','--channels=1'];
const monitors=[];
try {
 for(const name of ['a','b']) {
  run('pactl','load-module','module-null-sink','sink_name='+name,'rate=16000','channels=1');
  const p=spawn('parec',['-d',name+'.monitor','--latency-msec=20',...fmt]);
  const data=[];
  p.stdout.on('data',b=>data.push(b));
  monitors.push({p,data,name});
 }
 await delay(2400);
 const start=performance.now();
 await Promise.all(monitors.map(({name},i)=>new Promise((resolve,reject)=>{
  const pcm=Int16Array.from({length:rate*4},(_,j)=>Math.round(6000*Math.sin(2*Math.PI*(i?830:430)*j/rate)));
  const p=spawn('paplay',['-d',name,'--latency-msec=50',...fmt]);
  p.on('exit',code=>code?reject(Error('playback')):resolve());
  p.stdin.end(Buffer.from(pcm.buffer));
 })));
 console.log('elapsed ms',Math.round(performance.now()-start));
 await delay(350);
 for(const [i,{p,data,name}] of monitors.entries()){
  p.kill();
  const buf=Buffer.concat(data);
  const x=new Int16Array(buf.buffer,buf.byteOffset,buf.length/2);
  const start=x.findIndex(v=>Math.abs(v)>500);
  assert.ok(start>=0);
  const power=(samples,f)=>Math.hypot(...[Math.sin,Math.cos].map(fn=>samples.reduce((a,v,j)=>a+v*fn(2*Math.PI*f*j/rate),0)))/samples.length;
  const primary=x.slice(start,start+rate*4);
  primary.fill(0,rate,2*rate);
  const lost=x.slice(start+rate,start+2*rate);
  assert.equal(power(primary.subarray(rate,2*rate),i?830:430),0);
  assert.ok(power(lost,i?830:430)>2500);
  assert.ok(power(lost,i?430:830)<10);
  console.log(name,'active samples',x.findLastIndex(v=>Math.abs(v)>500)-start+1,'missing second present, isolated');
 }
} finally {for(const {p} of monitors)p.kill(); run('pulseaudio','-k');}
