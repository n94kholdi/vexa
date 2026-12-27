import fs from 'node:fs';
import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {monitorEventLoopDelay} from 'node:perf_hooks';

export function protectCapture(log=console.log) {
  const child=spawn('python3',[fileURLToPath(new URL('./capture_cpu.py',import.meta.url))],
    {stdio:['ignore','inherit','inherit']});
  child.unref();
  child.on('error',()=>log('[medical] affinity unavailable'));
  child.on('exit',code=>{if(code)log('[medical] affinity unavailable');});
  return ()=>child.kill();
}

function cpuStats() {
  try {
    const rows=fs.readFileSync('/sys/fs/cgroup/cpu.stat','utf8').trim().split('\n');
    return Object.fromEntries(rows.map(row=>row.split(' ')));
  } catch { return {}; }
}

const RATE = 16000, FRAME = RATE / 10;
const MAX_SKEW = 8 * RATE; // bound delay from disconnected tracks

// The decoded tracks include silent blocks. Each track's sample count is its
// clock, independent of Playwright delivery jitter and Node timer throttling.
export function stream(url, socket = () => new WebSocket(url), log = s => console.log('[medical] ' + s)) {
  // Keep only unsent 100 ms frames. Absolute sample positions survive eviction.
  const mix = new Map();
  const positions = new Map();
  const relay = url.includes('/spool/');
  const warnings = new Set(['unknown']); // Network and sender coverage cannot be established here.
  const timing = new Map(), observations = [], lastNote=new Map();
  let interval, delay, previousCpu, previousTime, previousSamples=new Map();
  const network=new Map();
  function report() {
    const now=performance.now(), cpu=cpuStats();
    const tracks=[];
    for(const [id,t] of timing) {
      tracks.push([id,t.samples-(previousSamples.get(id)??0),Math.round(t.drift)]);
      previousSamples.set(id,t.samples);
    }
    log('timing '+JSON.stringify({elapsedMs:Math.round(now-previousTime),tracks,
      rtp:[...network.values()],queued:tail-sent,loopMaxMs:Math.round(delay.max/1e6),
      throttled:(cpu.nr_throttled-previousCpu.nr_throttled)||0,
      throttledMs:Math.round((cpu.throttled_usec-previousCpu.throttled_usec)/1000)||0}));
    delay.reset();
    previousCpu=cpu;
    previousTime=now;
  }
  function note(code, value=0) {
    warnings.add(code);
    if (tail-(lastNote.get(code)??-Infinity)<RATE*10) return;
    lastNote.set(code,tail);
    if(code==='gap') log('source gap ms '+value);
    if (observations.length < 128) observations.push([code,tail,Math.min(2147483647,Math.round(Math.abs(value)))]);
  }
  function observe(id, count, gap, sequence) {
    const now = performance.now();
    const prev = timing.get(id);
    if (gap) note('gap',gap);
    if (!prev && sequence > 0) warnings.add("queue");
    if (!prev && timing.size) note('track');
    if (prev && sequence != null && sequence !== prev.sequence + 1) warnings.add('queue');
    const begin = prev?.begin ?? now;
    const samples = (prev?.samples ?? 0) + count;
    const firstCount = prev?.firstCount ?? count;
    const drift = now - begin - 1000 * (samples-firstCount) / RATE;
    if (Math.abs(drift) > 500 && !prev?.drifting) note('clock',drift);
    timing.set(id,{begin,firstCount,samples,sequence,drift,drifting: Math.abs(drift)>500});
  }
  let ws, ready = false, closing = false, ended = false, sent = 0, tail = 0, peak = 0;
  let retry, watchdog, firstAudio, captureEnd;
  let complete;
  const done = new Promise(resolve => { complete = resolve; });

  function finish(reason) {
    if (ended) return;
    ended = true;
    if(interval) { clearInterval(interval); report(); delay.disable(); }
    clearTimeout(watchdog);
    clearTimeout(retry);
    log(reason);
    complete();
  }

  function pump() {
    if (!ready || ended || ws.readyState !== 1) return;
    // Wait for all live tracks, with a bounded delay if a participant leaves.
    const aligned = Math.min(tail - RATE, ...positions.values());
    const target = closing ? tail : Math.floor(Math.max(aligned, tail - MAX_SKEW) / FRAME) * FRAME;
    while (sent < target) {
      if (ws.bufferedAmount > 320000) {
        retry ??= setTimeout(() => { retry = undefined; pump(); }, 40);
        return;
      }
      const n = Math.min(FRAME, target - sent);
      const block = mix.get(sent);
      const pcm = new Int16Array(n);
      for (let i = 0; i < n; i++) {
        pcm[i] = Math.round(Math.max(-1, Math.min(1, block[i])) * 32767);
        peak = Math.max(peak, Math.abs(pcm[i]));
      }
      ws.send(pcm);
      mix.delete(sent);
      sent += n;
      if (sent % (5 * RATE) === 0) {
        log('seconds ' + sent / RATE + ' signal ' + (peak > 200));
        peak = 0;
      }
    }
    if (closing) {
      // A transport success cannot prove source completeness. Report timing
      // deficits separately so a usable partial recording is still saved.
      const deficit = captureEnd - firstAudio - 1000 * sent / RATE;
      if (deficit > 500) log('capture deficit ms ' + Math.round(deficit));
      if (deficit > 500) warnings.add('clock');
      if (relay) {
        ready = false;
        ws.send(JSON.stringify({type:'stop', warnings:[...warnings],observations}));
        return; // the relay confirms durable storage, not merely a socket flush
      }
      ws.send(JSON.stringify({type:'stop'}));
      // Wait until the transport has flushed the last binary frame and Stop.
      ready = false;
      const flushed = () => {
        if (ended) return;
        if (ws.bufferedAmount) retry = setTimeout(flushed, 40);
        else finish('stop ' + sent);
      };
      flushed();
    }
  }

  function stop() {
    if (!closing && !ended) {
      captureEnd=performance.now();
      closing = true;
      if (!ws) finish('no signal');
      else {
        clearTimeout(watchdog);
        watchdog = setTimeout(() => { finish('drain-timeout'); ws.close(); }, 15000);
        pump();
      }
    }
    return done;
  }

  function start() {
    firstAudio = previousTime = performance.now();
    previousCpu=cpuStats();
    delay=monitorEventLoopDelay({resolution:40});
    delay.enable();
    interval=setInterval(report,2000);
    ws = socket();
    ws.onopen = () => ws.send(JSON.stringify({type:'start'}));
    ws.onmessage = ({data}) => {
      const {type} = JSON.parse(data);
      if (['started','rolling_window_done','rolling_error','error','saved','final_done'].includes(type)) log(type);
      if (relay && type === 'committed' && closing) finish('stop ' + sent);
      if (type === 'started') { ready = true; pump(); }
    };
    ws.onerror = () => finish('socket-error');
    ws.onclose = e => finish('closed ' + e.code);
    clearTimeout(watchdog);

  }

  watchdog = setTimeout(stop, 90000);
  return {stop, health({packets,concealed,observed,rows=[]}) {
    if (!observed || closing) return;
    // Only numeric counter rows may leave the page. Never log page-provided strings.
    if(Array.isArray(rows)) for(const row of rows.slice(0,128)) {
      if(!Array.isArray(row)||row.length!==9||!row.every(Number.isSafeInteger)) continue;
      if(network.size<128||network.has(row[0])) network.set(row[0],row);
      if(row[8]>0) note('loss',row[8]);
    }
    if (Number.isSafeInteger(packets) && packets > 0) note("loss",packets);
    if (Number.isSafeInteger(concealed) && concealed > 0) note("concealed",concealed);
  }, feed(id, pcm, gap=0, sequence) {
    if (!Number.isSafeInteger(id)||!Number.isSafeInteger(gap)) { warnings.add('worker'); return; }
    if (gap < 0) { note(gap === -2 ? 'track' : 'worker'); return; }
    if (ended || closing || !pcm.length) return;
    if (!ws) {
      if (!pcm.some(x => Math.abs(x) > .001)) return;
      start();
    }
    observe(id, pcm.length, gap, sequence);
    // Align a newly connected track with the latest block. A late track
    // resumes at the first unsent sample, never overwriting transmitted PCM.
    const cursor = positions.get(id) ?? Math.max(0, tail - pcm.length);
    if (cursor < sent) { note('late',sent-cursor); log('late-track'); }
    const offset = Math.max(sent, cursor);
    const end = offset + pcm.length;
    for (let i = offset; i < end;) {
      const base = i - i % FRAME;
      let block = mix.get(base);
      if (!block) {
        block = new Float32Array(FRAME);
        mix.set(base, block);
      }
      const until = Math.min(end, base + FRAME);
      for (; i < until; i++) block[i-base] += pcm[i-offset];
    }
    positions.set(id, end);
    if (end > tail) {
      tail = end;
      clearTimeout(watchdog);
      watchdog = setTimeout(() => { note('stall'); log('stalled'); stop(); }, 30000);
    }
    pump();
  }};
}

// Only the selected ephemeral bot receives a consultation-scoped stream URL.
export function connect(inv) {
  const file = '/tmp/medical-stream.json';
  if (!fs.existsSync(file)) return;
  const {url, meeting} = JSON.parse(fs.readFileSync(file, 'utf8'));
  fs.unlinkSync(file);
  if (inv.meetingUrl?.split('?')[0] !== meeting) return;
  protectCapture();
  return stream(url);
}

// Preserve Float32 samples across Playwright without serializing thousands
// of JS numbers per worklet block. Silence carries only the sample count.
export function unpack(count, base64) {
  if (!Number.isSafeInteger(count) || count < 1 || count > 16384) throw Error('Invalid PCM length');
  if (base64 === null) return new Float32Array(count);
  const bytes = Buffer.from(base64, 'base64');
  if (bytes.length !== count * 4) throw Error('Incomplete PCM block');
  return new Float32Array(bytes.buffer, bytes.byteOffset, count);
}

// Installed only for a consented Medical bot. Read decoded frames from
// MediaStreamTracks before Chrome schedules them on an audio output device.
export function installMixer() {
  // Compare media time with the integrated sample clock. Require three
  // consecutive forward offsets so a scheduling spike can unwind.
  function frameClock() {
    let expected, sustained=0, minimum=Infinity;
    return (timestamp,duration)=>{
      expected ??= timestamp;
      const offset=timestamp-expected;
      expected+=duration;
      if(offset<50000) { sustained=0; minimum=Infinity; return 0; }
      minimum=Math.min(minimum,offset);
      if(++sustained<3) return 0;
      const step=minimum;
      expected+=step;
      sustained=0;
      minimum=Infinity;
      return step;
    };
  }
  if(typeof window==='undefined') return frameClock;
  window.__medicalCapture = ({onAudio}) => {
    const tracks = new Map(), pending = new Set();
    let next = 0, timer, closing;
    function transmit(id, block, gap, sequence) {
      const job = Promise.resolve(onAudio(id, block, Math.round(gap/1000), sequence));
      pending.add(job);
      job.then(()=>pending.delete(job),()=>pending.delete(job));
    }

    // Streaming low-pass resampler. Keep the FIR history and rational phase
    // across AudioData boundaries, including 44.1 kHz and partial end frames.
    function converter(rate, output) {
      if (rate === 16000) return x => output(x);
      const ring = new Float32Array(64);
      const phases = new Map();
      const cut = Math.min(1, 16000 / rate) * .9;
      let pos = 0, phase = 0;
      function coefficients(p) {
        if (!phases.has(p)) {
          const taps = new Float32Array(63);
          let sum=0;
          for(let k=0;k<taps.length;k++) {
            const x = Math.PI * (k - 31 - p / 16000);
            taps[k] = (x ? Math.sin(cut*x)/x : cut) * (.5-.5*Math.cos(2*Math.PI*k/62));
            sum+=taps[k];
          }
          phases.set(p,taps.map(t=>t/sum));
        }
        return phases.get(p);
      }
      return x => {
        ring[pos] = x;
        phase += 16000;
        while(phase >= rate) {
          phase -= rate;
          const taps=coefficients(phase);
          let value=0;
          for(let k=0;k<taps.length;k++) value+=taps[k]*ring[(pos-k)&63];
          output(value);
        }
        pos=(pos+1)&63;
      };
    }

    async function read(id, reader) {
      const clock=frameClock();
      let sequence=0, rate, push, gap=0, n=0, block=new Float32Array(4096);
      function add(x) {
        block[n++]=x;
        if(n===block.length) {
          transmit(id,block,gap,sequence++);
          gap=0;
          block=new Float32Array(4096);
          n=0;
        }
      }
      try {
        for (;;) {
          const {value:frame,done}=await reader.read();
          if(done) break;
          try {
            gap += clock(frame.timestamp,frame.duration);
            if(rate!==frame.sampleRate) { rate=frame.sampleRate; push=converter(rate,add); }
            const mono=new Float32Array(frame.numberOfFrames);
            frame.copyTo(mono,{format:'f32-planar',planeIndex:0});
            if(frame.numberOfChannels>1) {
              const plane=new Float32Array(mono.length);
              for(let c=1;c<frame.numberOfChannels;c++) {
                frame.copyTo(plane,{format:'f32-planar',planeIndex:c});
                for(let i=0;i<mono.length;i++) mono[i]+=plane[i];
              }
            }
            for(let i=0;i<mono.length;i++) push(mono[i]/frame.numberOfChannels);
          } finally { frame.close(); }
        }
      } finally {
        if(n) transmit(id,block.slice(0,n),gap,sequence++);
        reader.releaseLock();
      }
    }

    // Chromium can transfer the decoded stream to a worker. Consume frames
    // there even when Meet's UI is busy. Only complete blocks cross back.
    const workerSource = `
      ${frameClock.toString()}
      ${converter.toString()}
      ${read.toString()}
      const readers = new Map();
      function transmit(id,block,gap,sequence) {
        postMessage({id,block,gap,sequence},[block.buffer]);
      }
      onmessage = ({data:{id,stream}}) => {
        if (!stream) { readers.get(id)?.cancel(); return; }
        const reader=stream.getReader();
        readers.set(id,reader);
        read(id,reader).catch(()=>postMessage({id,error:true})).finally(()=>{
          readers.delete(id);
          postMessage({id,done:true});
        });
      };
    `;
    const url=URL.createObjectURL(new Blob([workerSource],{type:'application/javascript'}));
    // Only trust the URL for this exact locally generated worker. A page may
    // disallow custom policies entirely. In that case read from the processor
    // directly and preserve the degraded worker warning through Stop.
    let worker;
    const localReaders=new Map();
    try {
      const policy=globalThis.trustedTypes?.createPolicy('medical-pcm',{
        createScriptURL(value) {
          if(value!==url) throw new TypeError('unexpected worker URL');
          return url;
        }
      });
      worker=new Worker(policy ? policy.createScriptURL(url) : url,{name:'medpcm'});
    } catch {
      console.warn('[medical] worker unavailable, using page reader');
      onAudio(0,new Float32Array(1),-1);
    }
    const jobs=new Map();
    if(worker) worker.onmessage=({data:{id,block,gap,sequence,error,done}})=>{
      if(block) transmit(id,block,gap,sequence);
      if(error) onAudio(id,new Float32Array(1),-1);
      if(error) console.error('[medical] capture failed');
      if(done) { jobs.get(id)?.(); jobs.delete(id); }
    };
    if(worker) worker.onerror=()=>{
      console.error('[medical] capture worker failed');
      onAudio(0,new Float32Array(1),-1);
      for(const resolve of jobs.values()) resolve();
      jobs.clear();
    };

    function scan() {
      if(closing) return;
      for(const element of document.querySelectorAll('audio,video')) {
        const stream=element.srcObject;
        if(!(stream instanceof MediaStream)) continue;
        for(const track of stream.getAudioTracks()) {
          if(track.readyState!=='live' || tracks.has(track.id)) continue;
          const processor=new MediaStreamTrackProcessor({track,maxBufferSize:512});
          const id=next++;
          const job=new Promise(resolve=>jobs.set(id,resolve)).finally(()=>tracks.delete(track.id));
          const readable=processor.readable;
          if(worker) worker.postMessage({id,stream:readable},[readable]);
          else {
            const reader=readable.getReader();
            localReaders.set(id,reader);
            read(id,reader).catch(()=>onAudio(id,new Float32Array(1),-1)).finally(()=>{
              localReaders.delete(id);
              jobs.get(id)?.();
              jobs.delete(id);
            });
          }
          tracks.set(track.id,{id,job,processor});
        }
      }
    }
    let polling=false;
    async function health() {
      if (polling || !window.__medicalHealth || !window.__medicalStats) return;
      polling=true;
      try { await window.__medicalStats(await window.__medicalHealth()); }
      catch { /* coverage remains unknown */ }
      finally { polling=false; }
    }
    const change = () => onAudio(0,new Float32Array(1),-2);
    function start() {
      navigator.mediaDevices?.addEventListener('devicechange', change);
      document.addEventListener('playing',scan,true);
      timer=setInterval(()=>{scan(); health();},500);
      scan();
    }
    function stop() {
      if (!closing) closing=(async()=>{
        clearInterval(timer);
        navigator.mediaDevices?.removeEventListener('devicechange', change);
        document.removeEventListener('playing',scan,true);
        const active=[...tracks.values()];
        for(const t of active) {
          if(worker) worker.postMessage({id:t.id});
          else localReaders.get(t.id)?.cancel().catch(()=>{});
        }
        await Promise.allSettled(active.map(t=>t.job));
        worker?.terminate();
        URL.revokeObjectURL(url);
        await Promise.allSettled([...pending]);
      })();
      return closing;
    }
    return {start,stop,streamCount:()=>tracks.size};
  };
}

// Install before navigation. Keep only counters for audio, never IDs or media.
export function installHealth() {
  const proto = globalThis.RTCPeerConnection?.prototype;
  if (!proto || globalThis.__medicalHealth) return;
  const peers = new Set();
  const streams=new WeakMap();
  let next=0;
  const original = proto.setRemoteDescription;
  proto.setRemoteDescription = function (...args) {
    const result = original.apply(this,args);
    peers.add(this);
    return result;
  };
  globalThis.__medicalHealth = async () => {
    let packets=0, concealed=0, observed=0;
    const rows=[];
    for (const pc of peers) {
      if (pc.connectionState === 'closed') { peers.delete(pc); continue; }
      const stats = await pc.getStats();
      if(!streams.has(pc)) streams.set(pc,new Map());
      const ids=streams.get(pc);
      stats.forEach(s => {
        if (s.type !== 'inbound-rtp' || s.kind !== 'audio') return;
        if (Number.isSafeInteger(s.packetsLost)) packets += Math.max(0,s.packetsLost);
        if (Number.isSafeInteger(s.concealedSamples)) concealed += s.concealedSamples;
        if(!ids.has(s.id)) ids.set(s.id,next++);
        rows.push([ids.get(s.id),s.packetsReceived,s.packetsLost,s.concealedSamples,
          s.totalSamplesReceived,s.insertedSamplesForDeceleration,s.removedSamplesForAcceleration,
          s.jitterBufferEmittedCount,s.packetsDiscarded].map(x=>Number.isSafeInteger(x)?x:-1));
        observed++;
      });
    }
    return {packets,concealed,observed,rows};
  };
}

// Keep Vexa's native AudioWorklet. Include silent frames in the recording
// so silence does not collapse the timeline. Wait for in-flight bindings at Stop.
export function installNative() {
  window.__medicalCapture = options => {
    const next = new Map(), pending = new Set();
    const native = window.VexaBrowserUtils.createGmeetCapture({
      ...options, silenceThreshold: -1,
      onAudio(id, pcm) {
        const seq = next.get(id) ?? 0;
        next.set(id, seq + 1);
        const job = Promise.resolve(options.onAudio(id, pcm, 0, seq));
        pending.add(job);
        job.then(() => pending.delete(job), () => pending.delete(job));
      }
    });
    let timer;
    async function health() {
      try {
        if (window.__medicalHealth) await window.__medicalStats(await window.__medicalHealth());
      } catch { /* network coverage stays unknown */ }
    }
    return {
      start() { timer = setInterval(health, 1000); return native.start(); },
      streamCount: () => native.streamCount(),
      async stop() {
        clearInterval(timer);
        native.stop();
        await Promise.allSettled([...pending]);
      }
    };
  };
}
