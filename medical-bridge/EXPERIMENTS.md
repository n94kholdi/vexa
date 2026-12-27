# Capture experiments

Use this branch for synthetic testing only. The integration branch uses Vexa's native AudioWorklet. This branch adds a decoded-track worker with a streaming FIR resampler, CPU affinity and a separate playback monitor for tests. The launcher and relay no longer stop healthy recordings on a pilot timer. Stop manually or end the meeting. Startup, stall and socket timeouts still apply. Medical enforces its own MAX_RECORDING_SECONDS (default three hours). Budget at least 115 MB per hour for raw 16 kHz mono PCM alone, plus database overhead and Medical's own copies. Protect and monitor the private volume.

## Why this remains experimental

In prior 98-second local runs on the custom path, mixed durations were 96.38 s with competing work, 63.24 s with competing work and the monitor, and 34.29 s with the monitor after the other runs. In the last two trials, 17 and 44 of 97 marker tones were absent on both paths respectively. None reported receiver quota throttling. Order, thermal conditions and sender scheduling were uncontrolled. These trials cannot attribute the problem to the monitor, CPU affinity, a particular machine or the native algorithm.

## Reproduce and isolate

Build the test image in README.md. Use a disposable Linux Docker host with cgroup v2 and four or more logical CPUs. Never run capture_cpu.py directly on a shared host. It adjusts thread affinity within a dedicated bot PID namespace. The last two available logical CPUs are assigned to audio and WebRTC threads. This is best effort, with no host-wide reservation.

1. Check sample handling without real-time scheduling. Run the Node and journal suites in README.md. Exercise replay.test.mjs with 90 s of signed little-endian 24 kHz mono synthetic PCM via stdin and the test script as a mounted file in the bot working directory. Require 1,440,000 output samples, maximum difference of one PCM unit and correlation above 0.999. The 1,010 s accelerated mixer case also checks delayed tracks across the former cap.
2. Run the same 98 s synthetic WebRTC probe in three modes. Use the same image, 4096 CPU shares, three tracks, PulseAudio and rendering load. Change only capture and affinity. The explicit test duration is independent of the production timeline. There is no Meet, model provider or Medical server in this probe.

```sh
python rtc-pair.py --endurance --pulse --load=75 --verify --native --no-affinity
python rtc-pair.py --endurance --pulse --load=75 --verify --no-affinity
python rtc-pair.py --endurance --pulse --load=75 --verify
```

3. Repeat each mode idle (--load=0), with renderer load alone, then with --competition to add four variable-duty workers. Interleave modes in randomized order with cooldowns. Collect at least five trials per cell on both the original host and a dedicated Linux machine. Record host temperature, clock speeds, virtualization settings, CPU pressure, cgroup throttling and image IDs. Compare sender generation and wall time, track sample counts, packet loss, discards, concealment, acceleration and mixer duration. RTP identifiers and decoded track numbers are independent. Compare runs using the same load before attributing a difference to a mode.
4. Repeat with --backup to capture a separate PulseAudio null sink in memory. Run chrome-sink.test.mjs with the same offline Node command as clock.test.mjs to inject primary drops across two browsers. Check the correct tone survives and the other browser stays isolated. A sink shares upstream WebRTC impairment. Never splice it automatically.
5. Before any real use, require every marker on the expected paths, under 500 ms duration error, no unexplained timing or loss flags, and review each marker's duration. A one-second tone present for only 50 ms still counts as detected. The 97 markers run from 1,000 to 4,840 Hz on one stream. --verify checks presence, primary duration and key capture warnings. Inspect all other counters separately. Preserve all failures.
6. Extend the controlled marker sequence and harness deadlines for a full hour in real time. Verify CPU and memory trends, disk growth, delayed relay acknowledgements and recovery after connection loss and restart. Independently compare ordered source markers, mixed PCM and the final Medical WAV checksum. A matching receipt only proves downstream delivery. A short pass or accelerated replay cannot establish consultation readiness.

## Four-vCPU VM check

Run one synthetic session at a time. Check available memory and storage with `free -h` and `df -h`. Inspect the receiver container's /sys/fs/cgroup/cpu.max and cpuset.cpus.effective. The launcher preflight needs four eligible CPUs and four CPUs of quota or unlimited quota. A guest reporting four virtual sockets does not establish dedicated capacity. Ask the host whether CPU time is shared and monitor steal time (the st column of `vmstat 1`) during each trial. Compare idle and loaded trials on the same host. The helper can reserve CPUs only within its container.

Start with the three commands above without --competition. On a four-vCPU guest the four additional workers plus the local sender and receiver may saturate the VM. Treat that condition as an overload test. On a larger machine --cpus=4 limits only the receiver's quota and does not reproduce a four-vCPU guest. Repeat on dedicated hardware before attributing any improvement to server size.
