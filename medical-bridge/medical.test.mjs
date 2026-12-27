import test from 'node:test';
import assert from 'node:assert/strict';
import {stream} from './medical.mjs';

function harness() {
  const events = [], frames = [];
  const ws = {readyState:1, bufferedAmount:0, send(value) {
    if (typeof value === 'string') events.push(JSON.parse(value).type);
    else { assert.equal(events.at(-1), 'start'); frames.push(value); }
  }};
  const bridge = stream('mock', () => ws, () => {});
  function ready() { ws.onopen(); ws.onmessage({data:'{"type":"started"}'}); }
  return {bridge, ws, events, frames, ready};
}

test('bursts of two simultaneous tracks, silence, congestion and partial tail', async () => {
  const {bridge, ws, events, frames, ready} = harness();
  const length = 81*16000+729;
  const expected = new Int16Array(length);
  for (let i=0; i<length; i+=4096) {
    const n = Math.min(4096, length-i);
    const a = Float32Array.from({length:n}, (_,j) => i>32000 && i<96000 ? 0 : ((i+j)%101)/256);
    const b = new Float32Array(n).fill(i>280000 ? -.25 : 0);
    for(let j=0;j<n;j++) expected[i+j] = Math.round((a[j]+b[j])*32767);
    bridge.feed(1,a);
    bridge.feed(2,b);
    if(i===4096*80) ready();
    if(i===4096*100) ws.bufferedAmount=400000;
  }
  assert.ok(frames.length>200);
  const done=bridge.stop();
  ws.bufferedAmount=0;
  await done;
  await bridge.stop();
  assert.deepEqual(events,['start','stop']);
  assert.ok(Buffer.concat(frames.map(f=>Buffer.from(f.buffer))).equals(Buffer.from(expected.buffer)));
});

test('stop before Medical ready flushes exactly once', async () => {
  const {bridge, events, frames, ready} = harness();
  bridge.feed(1,new Float32Array(4001).fill(.25));
  const done=bridge.stop();
  ready();
  await done;
  assert.equal(frames.reduce((n,f)=>n+f.length,0),4001);
  assert.deepEqual(events,['start','stop']);
});

test('silence cannot start a call and capture continues past the old pilot cap until explicit stop', async () => {
  const {bridge, ws, frames, ready} = harness();
  bridge.feed(1,new Float32Array(4096));
  assert.equal(ws.onopen,undefined);
  bridge.feed(1,new Float32Array(100*16000).fill(.125));
  ready();
  assert.ok(frames.length>=640);
  await bridge.stop();
  assert.equal(frames.reduce((n,f)=>n+f.length,0),100*16000);
});

test('slow track stays aligned after a four-second delivery gap', async () => {
  const {bridge,frames,ready}=harness();
  const block=new Float32Array(4096).fill(.25);
  bridge.feed(1,block); bridge.feed(2,block); ready();
  for(let i=0;i<16;i++) bridge.feed(1,block);
  for(let i=0;i<16;i++) bridge.feed(2,block);
  await bridge.stop();
  assert.equal(frames.reduce((n,f)=>n+f.length,0),17*4096);
  assert.ok(frames.every(f=>f.every(x=>x===16384)));
});

test('long consultations preserve both tracks beyond 10000 chunks', async t => {
  t.mock.timers.enable({apis:['setTimeout']});
  const {bridge,frames,events,ready}=harness();
  const block=new Float32Array(16000).fill(.125);
  for(let i=0;i<1010;i++) {
    bridge.feed(1,block);
    if(!i) ready();
    if(i<1008) bridge.feed(2,block);
    t.mock.timers.tick(2000);
  }
  assert.deepEqual(events,['start']);
  bridge.feed(2,block); bridge.feed(2,block);
  await bridge.stop();
  assert.equal(frames.length,10100);
  assert.ok(frames.every(f=>f.every(x=>x===8192)));
});


test('a clock deficit is flagged even if the socket drains successfully', async t => {
  const events=[];
  const ws={readyState:1,bufferedAmount:0,send(){}};
  const clock=t.mock.method(performance,'now',()=>100);
  const bridge=stream('',()=>ws,entry=>events.push(entry));
  bridge.feed(0,new Float32Array(16000).fill(.25));
  ws.onmessage({data:'{"type":"started"}'});
  clock.mock.mockImplementation(()=>5100);
  await bridge.stop();
  assert.ok(events.includes('capture deficit ms 4000'));
  assert.ok(events.includes('stop 16000'));
});

test('relay waits for disk commit and reports timestamp, worker and sequence loss', async () => {
  const events=[];
  const ws={readyState:1,bufferedAmount:0, send(value) {
    if(typeof value==='string') events.push(JSON.parse(value));
  }};
  const bridge=stream('ws://local/spool/test',()=>ws,()=>{});
  const pcm=new Float32Array(4001).fill(.25);
  bridge.feed(1,pcm,0,0);
  ws.onopen();
  ws.onmessage({data:'{"type":"started"}'});
  bridge.feed(1,pcm,150,2);
  bridge.feed(1,[],-1);
  let done=false;
  const wait=bridge.stop().then(()=>{done=true;});
  await Promise.resolve();
  assert.equal(done,false);
  assert.deepEqual(events[1].warnings.sort(),['gap','queue','unknown','worker']);
  ws.onmessage({data:'{"type":"committed"}'});
  await wait;
});

test('network observations only include inbound audio counters', async () => {
  const {installHealth}=await import('./medical.mjs');
  globalThis.RTCPeerConnection=class {
    setRemoteDescription(){return 123;}
    async getStats(){return [
      {type:'inbound-rtp',kind:'audio',packetsLost:2,concealedSamples:400,id:'omit'},
      {type:'inbound-rtp',kind:'video',packetsLost:9},
      {type:'outbound-rtp',kind:'audio',packetsLost:8}
    ];}
  };
  try {
    installHealth();
    const pc=new RTCPeerConnection();
    assert.equal(pc.setRemoteDescription(),123);
    assert.deepEqual(await globalThis.__medicalHealth(),{packets:2,concealed:400,observed:1,rows:[[0,-1,2,400,-1,-1,-1,-1,-1]]});
  } finally {delete globalThis.RTCPeerConnection;delete globalThis.__medicalHealth;}
});
test('timestamp jitter cancels and a sustained forward step is reported once', async () => {
  const {installMixer}=await import('./medical.mjs');
  const frameClock=installMixer();
  const check=frameClock();
  const gaps=[];
  for(let i=0;i<200;i++){
    const step=i>=90?120000:0;
    const gap=check(i*10000+step+(i%2)*9000,10000);
    if(gap)gaps.push(gap);
  }
  assert.deepEqual(gaps,[120000]);
});
test('repeated counters leave room for a later clock event',async()=>{
  const events=[];
  const ws={readyState:1,bufferedAmount:0,send(x){if(typeof x==='string')events.push(JSON.parse(x));}};
  const b=stream('ws://local/spool/test',()=>ws,()=>{});
  b.feed(0,new Float32Array([1]),0,0);
  ws.onopen();ws.onmessage({data:'{"type":"started"}'});
  for(let i=0;i<150;i++) b.health({observed:1,packets:1,concealed:20});
  b.feed(0,new Float32Array([1]),150,1);
  const done=b.stop();
  ws.onmessage({data:'{"type":"committed"}'});
  await done;
  assert.ok(events[1].observations.some(([code])=>code==='gap'));
});

test('relay drain latency stays separate from the source clock',async t=>{
  const clock=t.mock.method(performance,'now',()=>100);
  const events=[];
  const ws={readyState:1,bufferedAmount:0,send(x){if(typeof x==='string')events.push(JSON.parse(x));}};
  const b=stream('ws://local/spool/test',()=>ws,()=>{});
  b.feed(0,new Float32Array(4000).fill(.25),0,0);
  ws.onopen();
  const done=b.stop();
  clock.mock.mockImplementation(()=>8100);
  ws.onmessage({data:'{"type":"started"}'});
  assert.deepEqual(events[1].warnings,['unknown']);
  ws.onmessage({data:'{"type":"committed"}'});
  await done;
});
