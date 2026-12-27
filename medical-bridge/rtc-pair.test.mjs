import http from 'node:http';
import {chromium} from '../../modules/join/node_modules/playwright/index.mjs';
import {installNative,installMixer,stream,unpack,installHealth,protectCapture} from './dist/medical.mjs';
import {execFileSync,spawn} from 'node:child_process';
import fs from 'node:fs';
import assert from 'node:assert/strict';
const endurance=process.env.ENDURANCE==='1';
const separate=process.env.BACKUP==='1';
const pulse=process.env.PULSE==='1' && !process.env.SENDER;
if(pulse)execFileSync('pulseaudio',['--start','--exit-idle-time=-1']);
if(pulse){
 const pactl=(...args)=>execFileSync('pactl',args);
 pactl('load-module','module-null-sink','sink_name=tts_sink');
 pactl('load-module','module-remap-source','master=tts_sink.monitor','source_name=virtual_mic');
 pactl('set-default-source','virtual_mic');
 pactl('set-source-mute','virtual_mic','1');
 pactl('set-sink-mute','tts_sink','1');
 if(separate){
   pactl('load-module','module-null-sink','sink_name=record_sink','rate=48000','channels=2');
   process.env.PULSE_SINK='record_sink';
 }
}
const release=(process.env.SENDER || process.env.PIN==='0')?null:protectCapture();
let monitor;
const backup=[];
const browser=await chromium.launch({ignoreDefaultArgs:['--mute-audio'],args:['--disable-background-networking','--use-fake-device-for-media-stream','--use-fake-ui-for-media-stream','--allow-loopback-in-peer-connection','--autoplay-policy=no-user-gesture-required']});
try {
 const page=await browser.newPage();
 await page.route('**/*',r=>r.abort());
 await page.route('https://localhost/**',r=>r.fulfill({contentType:'text/html',body:'<html></html>'}));
 await page.goto('https://localhost/test');

 if(!process.env.SENDER)await page.evaluate(installHealth);
 await page.evaluate(async()=>{
    const fake=await navigator.mediaDevices.getUserMedia({audio:true});
    fake.getTracks().forEach(t=>t.stop());
    window.pc=new RTCPeerConnection({iceServers:[]});
    window.description=async sdp=>{
      await pc.setLocalDescription(sdp);
      for(let i=0;i<50&&pc.iceGatheringState!=='complete';i++)await new Promise(r=>setTimeout(r,50));
      return pc.localDescription.toJSON();
    };
 });
 if(process.env.SENDER){
  const offer=await page.evaluate(async endurance=>{
    window.generated=0;
    window.tones=[];
    for(const f of [440,660,880]){
      const track=new MediaStreamTrackGenerator({kind:'audio'});
      tones.push({writer:track.writable.getWriter(),f});
      pc.addTrack(track,new MediaStream([track]));
    }
    const epoch=performance.now();
    // Absolute pacing prevents an overloaded timer from shortening the synthetic source.
    setInterval(()=>{
      const due=Math.floor((performance.now()-epoch)/10);
      for(;generated<due;generated++){
        for(const {writer,f} of tones){
          const index=Math.floor((generated-window.ct-50)/100);
          const hz=f===440 && index>=0 && index<(endurance?97:11) ? 1000+index*(endurance?40:200) : f;
          const data=Float32Array.from({length:480},(_,j)=>.15*Math.sin(2*Math.PI*hz*(generated*480+j)/48000));
          const frame=new AudioData({format:'f32',numberOfChannels:1,numberOfFrames:480,sampleRate:48000,timestamp:generated*10000,data});
          writer.write(frame).then(()=>frame.close());
        }
      }
    },5);
    return await description(await pc.createOffer());
  },endurance);
  const server=http.createServer(async(req,res)=>{
    try{
      if(req.url==='/offer')return res.end(JSON.stringify(offer));
      if(req.url==='/answer'){
        const data=[];for await(const chunk of req)data.push(chunk);
        await page.evaluate(answer=>pc.setRemoteDescription(answer),JSON.parse(Buffer.concat(data)));
        return res.end('true');
      }
      if(req.url==='/schedule'){
        return res.end(JSON.stringify(await page.evaluate(()=>{
          window.start=performance.now();window.ct=generated;
          return true;
        })));
      }
      if(req.url==='/elapsed'){
        return res.end(JSON.stringify(await page.evaluate(()=>({senderWall:performance.now()-start,senderAudio:(generated-ct)/100}))));
      }
      res.writeHead(404);res.end();
    }catch{res.writeHead(500);res.end();}
  });
  server.listen(17822,'127.0.0.1',()=>console.log('ready'));
  await new Promise(resolve=>setTimeout(resolve,150000));
  server.close();
 }else{
 const call=async(path,data)=>{
   const response=await fetch('http://127.0.0.1:17822/'+path,data?{method:'POST',body:JSON.stringify(data)}:{});
   assert.ok(response.ok);
   return response.json();
 };
 const offer=await call('offer');
 const answer=await page.evaluate(async offer=>{
    window.tracks=[];
    pc.ontrack=({track})=>{
      const el=document.createElement('audio');
      el.srcObject=new MediaStream([track]);el.autoplay=true;document.body.append(el);
      tracks.push(track);
    };
    await pc.setRemoteDescription(offer);
    return await description(await pc.createAnswer());
 },offer);
 await call('answer',answer);
 await page.waitForFunction(()=>pc.connectionState==='connected'&&tracks.length===3);
 await page.waitForTimeout(1000);
 await page.exposeFunction('syncClock',call);
 const output=[];
 const counters=new Map();
 let sent=0, stop;
 const ws={readyState:1,bufferedAmount:0,send(value){
   if(typeof value !== 'string') {sent+=value.length;output.push(value);}
   else if(JSON.parse(value).type==='start') queueMicrotask(()=>ws.onmessage({data:'{"type":"started"}'}));
   else {stop=JSON.parse(value); queueMicrotask(()=>ws.onmessage({data:'{"type":"committed"}'}));}
 }};
 const reports=[];
 const bridge=stream('ws://localhost/spool/mock',()=>{queueMicrotask(()=>ws.onopen());return ws;},msg=>{if(msg.startsWith('timing '))reports.push(JSON.parse(msg.slice(7)));});
 await page.exposeFunction('__medicalStats',data=>bridge.health(data));
 if(pulse){
   monitor=spawn('parec',['-d',separate?'record_sink.monitor':'tts_sink.monitor','--latency-msec=20','--raw','--format=s16le','--rate=16000','--channels=1']);
   monitor.stdout.on('data',data=>backup.push(data));
 }
 await page.exposeFunction('__medicalPCM',(id,n,data,gap,seq)=>{
    const row=counters.get(id)??{n:0,absolute:0,maxGap:0};
    row.n+=n;row.absolute+=gap;row.maxGap=Math.max(row.maxGap,gap);
    counters.set(id,row);
    bridge.feed(id,unpack(n,data),gap,seq);
 });
 if(process.env.NATIVE==='1'){
   await page.addScriptTag({path:'/app/browser-utils.global.js'});
   await page.evaluate(installNative);
 }else await page.evaluate(installMixer);
 const callback=fs.readFileSync('./dist/capture-bridge.js','utf8').split('\n').find(line=>line.includes('if (w.__medicalPCM)'));
 await page.addScriptTag({content:'window.feed=(index,pcm,gap,sequence)=>{const w=window;'+callback+'}'});
 const throttle=()=>Object.fromEntries(fs.readFileSync('/sys/fs/cgroup/cpu.stat','utf8').trim().split('\n').map(l=>l.split(' ')));
 const initial=throttle();
 const before=performance.now();
 const result=await page.evaluate(async({seconds,load,tail})=>{

    const b=window.pc;
    const stats=async()=>[...(await b.getStats()).values()].filter(s=>s.type==='inbound-rtp'&&s.kind==='audio')
      .map(s=>[s.packetsReceived,s.packetsLost,s.concealedSamples,s.totalSamplesReceived,s.insertedSamplesForDeceleration,s.removedSamplesForAcceleration,s.jitterBufferEmittedCount,s.packetsDiscarded]);
    await new Promise(r=>setTimeout(r,1000));
    const first=await stats();
    const mixer=window.__medicalCapture({onAudio:window.feed});

    await syncClock('schedule');
    const start=performance.now();
    mixer.start();
    const busy=setInterval(()=>{const duty=seconds===98?[.35,.7,1,.5][Math.floor((performance.now()-start)/5)%4]:1;let end=performance.now()+load*duty;while(performance.now()<end){}},100);
    await new Promise(r=>setTimeout(r,seconds*1000));
    clearInterval(busy);
    const wall=performance.now()-start;
    const sender=syncClock('elapsed');
    const during=await stats();
    if(tail)await new Promise(r=>setTimeout(r,tail*1000));
    const totalWall=performance.now()-start;
    await mixer.stop();
    const last=during;
    b.close();
    return {wall,totalWall,...await sender,rtp:last.map((s,i)=>s.map((v,k)=>v-first[i][k]))};
 },{seconds:endurance?98:12,tail:+process.env.TAIL,load:+(process.env.LOAD||0)});
 await bridge.stop();
 const pcm=Buffer.concat(output.map(c=>Buffer.from(c.buffer)));
 function detect(pcm){
 if(endurance){
   // Select the strongest marker per 50ms block. Prevent adjacent-bin leakage
   // from counting the same interval for two markers.
   const counts=Array(97).fill(0);
   const coefficients=counts.map((_,i)=>2*Math.cos(2*Math.PI*(1000+i*40)/16000));
   const samples=new Int16Array(pcm.buffer,pcm.byteOffset,pcm.length/2);
   for(let j=0;j+800<=samples.length;j+=800){
     let best=(450*800)**2, winner=-1;
     for(let i=0;i<97;i++){
       let a=0,b=0;
       const c=coefficients[i];
       for(let k=j;k<j+800;k++){
         const v=samples[k]+c*a-b;
         b=a;a=v;
       }
       const power=a*a+b*b-c*a*b;
       if(power>best){best=power;winner=i;}
     }
     if(winner>=0)counts[winner]+=50;
   }
   return counts;
 }
 const counts=[];
 for(let f=1000;f<=3000;f+=200){
   let count=0;
   for(let j=0;j+1600<=pcm.length;j+=1600){
     let x=0,y=0;
     for(let k=0;k<800;k++){
       const v=pcm.readInt16LE(j+2*k),angle=k*2*Math.PI*f/16000;
       x+=v*Math.cos(angle);y+=v*Math.sin(angle);
     }
     if(Math.hypot(x,y)/800>450)count++;
   }
   counts.push(count*50);
 }
 return counts;
 }
 const counts=detect(pcm);
 const monitorMs=pulse?detect(Buffer.concat(backup)):null;
 if(endurance)console.log(JSON.stringify({progress:reports.filter((_,i)=>i%5===4).map(r=>[r.tracks[0]?.[2],r.loopMaxMs]),cpuSeconds:(throttle().usage_usec-initial.usage_usec)/1e6}));
 console.log(JSON.stringify({markersMs:counts,monitorMs,intervals:reports.length,last:reports.at(-1),throttled:throttle().nr_throttled-initial.nr_throttled,pulse,...result,tracks:[...counters.values()],sent:sent/16000,warnings:stop?.warnings,real:performance.now()-before}));
 assert.ok(reports.length>=3 && reports.some(row=>row.rtp.length===3&&row.tracks.length===3));
 if(result.totalWall-sent/16>500)assert.ok(stop.warnings.includes('clock'));
 if(process.env.VERIFY==='1'){
   if(separate)assert.ok(monitorMs.every(v=>v>0),'backup missing marker');
   assert.ok(counts.every(v=>v>0),'primary missing marker');
   assert.ok(Math.abs(sent/16-result.totalWall)<500,'primary duration mismatch');
   assert.ok(!stop.warnings.some(w=>['worker','clock','late','queue','gap'].includes(w)),'capture warning');
 }
 assert.equal(counters.size,3);
 assert.equal(result.rtp.length,3,'no inbound RTP');
 assert.ok(sent>0 && counts.some(ms=>ms>0),'no marker audio received');
 }
}finally{monitor?.kill();release?.();await browser.close();if(pulse)execFileSync('pulseaudio',['-k']);}
