ARG BOT_BASE=vexaai/vexa-bot:v012
FROM ${BOT_BASE}
COPY capture_cpu.py /app/core/meetings/services/bot/dist/capture_cpu.py
COPY medical.mjs /app/core/meetings/services/bot/dist/medical.mjs
USER root
RUN cd /app/core/meetings/services/bot/dist && \
    sed -i 's/inv.captureSignalEnabled ?? env.VEXA_CAPTURE_SIGNAL/false ?? env.VEXA_CAPTURE_SIGNAL/' index.js && \
    grep -q 'false ?? env.VEXA_CAPTURE_SIGNAL' index.js && node --check index.js && \
    sed -i -e '1i import {connect as medicalConnect, unpack, installMixer, installHealth} from "./medical.mjs";' \
      -e '/await context.exposeFunction(.*logBot/i\    if ((await import("node:fs")).existsSync("/tmp/medical-stream.json")) await context.addInitScript(installHealth);' \
      -e '/const observeRemoteAudio =/a\    const medical = medicalConnect(inv); if (medical) { await page.evaluate(installMixer); await page.exposeFunction("__medicalStats", data => medical.health(data)); await page.exposeFunction("__medicalPCM", (id, count, data, gap, sequence) => { if (gap < 0) { medical.feed(id, [], gap); return; } const pcm = unpack(count, data); observeRemoteAudio(pcm); medical.feed(id, pcm, gap, sequence); }); }' \
      -e 's/w.__vexaGmeetCapture = w.VexaBrowserUtils.createGmeetCapture(/w.__vexaGmeetCapture = (w.__medicalCapture || w.VexaBrowserUtils.createGmeetCapture)(/' \
      -e '/onAudio: (index, pcm) => {/a\                    if (w.__medicalPCM) { const bytes = new Uint8Array(pcm.buffer, pcm.byteOffset, pcm.byteLength); return w.__medicalPCM(index, pcm.length, pcm.some(x => x !== 0) ? btoa(String.fromCharCode(...bytes)) : null, gap, sequence); }' \
      -e 's/onAudio: (index, pcm) => {/onAudio: (index, pcm, gap, sequence) => {/' \
      -e '/if (countersTimer)$/i\        if (medical) { await Promise.race([page.evaluate(() => window.__vexaGmeetCapture?.stop()).catch(() => {}), new Promise(r=>setTimeout(r,3000))]); await medical.stop(); }' capture-bridge.js && \
    test "$(grep -c '__medicalPCM' capture-bridge.js)" = 2 && grep -q 'w.__medicalCapture' capture-bridge.js && grep -q 'await medical.stop' capture-bridge.js && \
    node --check capture-bridge.js && node --check medical.mjs
USER 10002:10002
