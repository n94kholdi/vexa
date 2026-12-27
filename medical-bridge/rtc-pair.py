"""Synthetic WebRTC probe. Two temporary containers, same loopback, no published ports."""
import argparse
import pathlib
import subprocess as sp
import uuid

parser=argparse.ArgumentParser()
parser.add_argument('--native',action='store_true',help='Use the native Vexa AudioWorklet')
parser.add_argument('--no-affinity',action='store_true',help='Do not pin receiver threads')
parser.add_argument('--endurance',action='store_true',help='98 seconds, variable renderer load and 97 markers')
parser.add_argument('--competition',action='store_true',help='Add four variable-duty workers in a separate container')
parser.add_argument('--cpus',type=float)
parser.add_argument('--load',type=int,default=0,choices=range(0,96),metavar='MS')
parser.add_argument('--verify',action='store_true',help='Require all markers and less than 500 ms drift')
parser.add_argument('--backup',action='store_true')
parser.add_argument('--pulse',action='store_true')
parser.add_argument('--tail',type=int,default=0,choices=range(11))
args=parser.parse_args()
if args.competition and not args.endurance:
    parser.error('--competition requires --endurance')
if args.backup and not args.pulse:
    parser.error('--backup requires --pulse')
flags=['-e',f'NATIVE={int(args.native)}','-e',f'PIN={int(not args.no_affinity)}',
       '-e',f'VERIFY={int(args.verify)}','-e',f'BACKUP={int(args.backup)}','--cpu-shares=4096','-e',f'TAIL={args.tail}','-e',f'PULSE={int(args.pulse)}','-e',f'LOAD={args.load}']
if args.cpus is not None:
    flags.append(f'--cpus={args.cpus}')
name='rtc-local-'+uuid.uuid4().hex[:12]
base='/app/core/meetings/services/bot'
image='medvexa-medical:continuous'
script=pathlib.Path(__file__).with_name('rtc-pair.test.mjs').resolve()
cmd=['docker','run','--rm','--pull=never','-e',f'ENDURANCE={int(args.endurance)}','-w',base,'--mount',f'type=bind,source={script},target={base}/pair.mjs,readonly','--entrypoint','node']
# Bounded background activity in a separate cgroup. No mounts or networking.
work = """
import multiprocessing as mp, time, hashlib
start=time.monotonic()
def busy(i):
    payload=bytes(32768)
    while time.monotonic()-start<135:
        t=time.monotonic()
        duty=(.35,.65,.90,.50)[int((t-start)/8)%4]
        while time.monotonic()<t+duty*.1:
            hashlib.sha256(payload).digest()
        time.sleep(max(0,t+.1-time.monotonic()))
workers=[mp.Process(target=busy,args=(i,)) for i in range(4)]
for w in workers: w.start()
for w in workers: w.join()
"""
comp=None
p=sp.Popen(cmd+['--network','bridge','--name',name,'-e','SENDER=1',image,'pair.mjs'],stdout=sp.PIPE)
try:
    if p.stdout.readline().strip()!=b'ready':
        raise RuntimeError('sender unavailable')
    if args.competition:
        comp=sp.Popen(['docker','run','--rm','--pull=never','--network','none','--name',name+'-load',
                       '--cpus=4','--entrypoint','python3',image,'-c',work])
    sp.run(cmd+['--network','container:'+name,*flags,image,'pair.mjs'],check=True,timeout=145)
    if comp and comp.poll() is not None:
        raise RuntimeError('background worker exited early')
finally:
    if comp and comp.poll() is None:
        sp.run(['docker','exec',name+'-load','cat','/sys/fs/cgroup/cpu.stat'])
        sp.run(['docker','stop','-t','1',name+'-load'],stdout=sp.DEVNULL)
        comp.wait(timeout=20)
    if p.poll() is None:
        sp.run(['docker','stop','-t','1',name],stdout=sp.DEVNULL,check=True)
    p.wait(timeout=20)
