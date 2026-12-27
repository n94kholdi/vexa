"""Linux-only scheduling for the dedicated ephemeral bot PID namespace."""
import os
import pathlib
import time
import sys

# Leave two CPUs for general work. No capabilities or realtime privileges.
eligible = sorted(os.sched_getaffinity(0))
quota, period = pathlib.Path('/sys/fs/cgroup/cpu.max').read_text().split()
adequate = len(eligible) >= 4 and (quota == 'max' or int(quota) >= 4 * int(period))
if '--check' in sys.argv:
    if not adequate:
        sys.exit('insufficient capture capacity')
    print('[medical] CPU preflight passed')
    sys.exit(0)
if not adequate:
    print('[medical] insufficient CPU headroom', flush=True)
if len(eligible) < 4:
    raise SystemExit(1)
audio = set(eligible[-2:])
general = set(eligible[:-2])
parent = os.getppid()
last = 0
while os.getppid() == parent:
    counts = [0, 0]
    failed = 0
    for task in pathlib.Path('/proc').glob('[0-9]*/task/[0-9]*'):
        try:
            if task.stat().st_uid != os.getuid():
                continue
            name = (task / 'comm').read_text(errors='replace').lower()
            capture = any(s in name for s in ('audio', 'pulse', 'webrtc', 'medpcm'))
            cpus = audio if capture else general
            tid = int(task.name)
            if os.sched_getaffinity(tid) != cpus:
                os.sched_setaffinity(tid, cpus)
            counts[int(capture)] += 1
        except (FileNotFoundError, ProcessLookupError):
            continue
        except OSError:
            failed += 1
    if time.monotonic() - last >= 5:
        print(f'[medical] affinity general={counts[0]} audio={counts[1]} failed={failed}', flush=True)
        last = time.monotonic()
    time.sleep(1)
