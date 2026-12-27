import os,sys,time,json,re,subprocess as sp,httpx,pathlib
from dotenv import dotenv_values
from contextlib import contextmanager
from medical_api import consultation, finish, launch
here=pathlib.Path(__file__).resolve().parent
compose=here.parent/'deploy/compose'
client=httpx.Client(trust_env=False,timeout=25)
def req(method,url,h,**kwargs):
    r=client.request(method,url,headers=h,**kwargs)
    if not r.is_success: raise RuntimeError((method,r.status_code,r.text[:0]))
    return r.json() if r.content else None
@contextmanager
def vexa():
    admin='http://127.0.0.1:18057/admin'
    gateway='http://127.0.0.1:18066'
    a={'X-Admin-API-Key':dotenv_values(compose/'.env')['ADMIN_TOKEN']}
    email=os.environ['VEXA_USER_EMAIL']
    uid=req('GET',admin+'/users/email/'+email,a)['id']
    t=req('POST',f'{admin}/users/{uid}/tokens?scopes=bot,tx',a)
    try:
        def api(method,path,**kw): return req(method,gateway+path,{'X-API-Key':t['token']},**kw)
        yield api
    finally:
        req('DELETE',admin+'/tokens/'+str(t['id']),a)
        print('key revoked')
image='medvexa-medical:continuous'

def smoke(silence):
    with consultation(False) as (url,state):
        js="""import fs from 'node:fs'; import {connect} from '/app/core/meetings/services/bot/dist/medical.mjs';
        fs.writeFileSync('/tmp/medical-stream.json',fs.readFileSync(0),{mode:0o600});
        const b=connect({meetingUrl:'mock'});
        b.feed(0,new Float32Array(32000).fill(.125));b.feed(1,new Float32Array(32000).fill(.125));
        setTimeout(()=>b.stop(),8000);"""
        if silence:js=js.replace('.125','0').replace('8000','500')
        sp.run(['docker','run','--rm','-i','--network','medvexadev_bots','--entrypoint','node',image,'--input-type=module','-e',js],input=json.dumps(dict(meeting='mock',url=url)).encode(),timeout=45,check=True)
        if silence:
            assert state()['integrity']['samples']==0 and not state()['has_audio']
        else:
            finish(state)
def runtime(tag):
    sp.run(['docker','compose','-p','medvexadev','up','-d','--no-deps','--no-build','--wait','runtime'],cwd=compose,env=dict(os.environ,BROWSER_IMAGE=tag),check=True,timeout=100)


scheduler='/app/core/meetings/services/bot/dist/capture_cpu.py'

def run(code):
    if not re.fullmatch('[a-z]{3}-[a-z]{4}-[a-z]{3}',code): raise ValueError('invalid meeting code')
    sp.run(['docker','run','--rm','--pull=never','--network','none','--entrypoint','python3',
            image,scheduler,'--check'],check=True,timeout=30)
    with vexa() as api, consultation(True) as (url,state):
        acct,=[a for a in api('GET','/bot-accounts')['accounts'] if a['usable'] and a['state']=='ok']
        if api('GET','/bots/status')['count']: raise RuntimeError('another bot is active')
        original=dotenv_values(compose/'.env')['BROWSER_IMAGE']
        if not original or original == image: raise RuntimeError('Configure the original BROWSER_IMAGE first')
        begin=time.monotonic()
        try:
            runtime(image)
            row=api('POST','/bots',json=dict(platform='google_meet',native_meeting_id=code,bot_account=acct['id'],bot_name='Medical recording bot',language='fa',recording_enabled=False,transcribe_enabled=False))
            print('requested',row.get('status'),row.get('id'))
            try:
                for i in range(45):
                    ids=sp.check_output(['docker','ps','-q','--filter','ancestor='+image],text=True).split()
                    if ids:break
                    time.sleep(1)
                cid,=ids
                # Higher relative priority only for this ephemeral bot.
                sp.run(['docker','update','--cpu-shares','4096',cid],check=True)
                sp.run(['docker','exec',cid,'python3',scheduler,'--check'],check=True)
                sp.run(['docker','exec','-i',cid,'node','-e',"require('fs').writeFileSync('/tmp/medical-stream.json',require('fs').readFileSync(0),{mode:384,flag:'wx'})"],input=json.dumps(dict(url=url,meeting='https://meet.google.com/'+code)).encode(),check=True)
                print('stream assigned')
                active=None
                prev=None;last=None;warnings=set();seen=0
                while time.monotonic()-begin<450 or active is not None:
                    if active is None:
                        status=next((x['status'] for x in api('GET','/meetings')['meetings'] if x['id']==row['id']),None)
                        if status!=last: print('stage',status,flush=True);last=status
                        if status=='active': active=time.monotonic()
                    logs=sp.run(['docker','logs',cid],capture_output=True,encoding='utf8',errors='replace')
                    if logs.returncode:break
                    # Retain only structured, numeric diagnostics when the bot exits.
                    diagnostics=re.findall(r'^\[medical\] (affinity general=\d+ audio=\d+ failed=\d+|timing \{["a-zA-Z0-9,:.\[\]\-]+\})$',logs.stdout,re.M)
                    for line in diagnostics[seen:]:
                        print(line,flush=True)
                    seen=len(diagnostics)
                    markers=re.findall(r'\[medical\] (started|seconds \d+ signal (?:true|false)|stop \d+|no signal|late-track|stalled|drain-timeout|overflow|backpressure|socket-error|error|rolling_window_done|rolling_error|closed \d+)',logs.stdout)
                    for warning in re.findall(r'\[medical\] (affinity unavailable|source gap ms \d+|capture deficit ms \d+|late-track|stalled|drain-timeout)',logs.stdout+logs.stderr):
                        if warning not in warnings:
                            print('WARNING possible incomplete audio:',warning,flush=True)
                            warnings.add(warning)
                    st=state()['status']
                    if st=='recording' and active is None:active=time.monotonic()
                    info=(st,markers[-1:] or '-',markers.count('rolling_window_done'))
                    if prev!=info:print(round(time.monotonic()-begin),info);prev=info
                    if any(m.startswith(('stop ','no signal','closed ','overflow','drain-timeout','socket-error','error')) for m in markers) or st in ('transcribing','transcribed','failed'):break
                    if 'no signal' in markers: break
                    if not api('GET','/bots/status')['count']:break
                    time.sleep(1)
            finally:
                print('stopping bot')
                api('DELETE','/bots/google_meet/'+code)
        finally:
            runtime(original)
        finish(state)
        if warnings:
            raise RuntimeError('Transcript saved with timing warnings. Check the original audio for gaps.')

if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='meet':
        run(sys.argv[2])
    elif len(sys.argv)==4 and sys.argv[1]=='recover':
        if not re.fullmatch('[0-9a-f]{32}',sys.argv[3]):sys.exit('invalid generation')
        launch(sys.argv[2], sys.argv[3], recover=True)
    elif sys.argv[1:]==['check']:
        with vexa() as api:
            print('active bots',api('GET','/bots/status')['count'])
            print('usable accounts',sum(a['usable'] for a in api('GET','/bot-accounts')['accounts']))
    elif sys.argv[1:] in (['mock'],['silence']):
        smoke(sys.argv[1]=='silence')
    else:
        sys.exit('Use check, mock, silence or meet <meeting-code>')
