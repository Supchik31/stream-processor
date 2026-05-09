
"""Apache CLF / Kaggle CSV → stream_processor
  python apache_adapter.py                          # synthetic
  python apache_adapter.py --file f.csv --mode replay --speedup 200
  python apache_adapter.py --file f.log --mode tail
"""
import argparse, asyncio, csv, random, re, signal, sys, time
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent))
import stream_processor as sp

_MO={"Jan":1,"Feb":2,"Mar":3,"Apr":4,"May":5,"Jun":6,"Jul":7,"Aug":8,"Sep":9,"Oct":10,"Nov":11,"Dec":12}
_TS=re.compile(r'(\d{2})/(\w{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2})\s([+-]\d{4})')
_LN=re.compile(r'(?P<ip>\S+)\s+\S+\s+\S+\s+\[(?P<ts>[^\]]+)\]\s+"(?P<req>[^"]+)"\s+(?P<st>\d{3})\s+\S+')
_EP=["/index.html","/about","/login","/logout","/api/v1/users","/api/v1/orders",
     "/api/v1/products","/api/v1/search","/api/v1/cart","/dashboard","/admin/users"]
_IP=[f"{a}.{b}.{c}.{d}" for a in(192,10,172) for b in range(1,6) for c in range(1,6) for d in range(1,10)]

def _clf_ts(s):
    m=_TS.match(s.strip())
    if not m: return time.time()
    d,mo,y,h,mi,sec,tz=m.groups()
    off=int(tz[:3])*3600+int(tz[0]+tz[3:])*60
    return datetime(int(y),_MO[mo],int(d),int(h),int(mi),int(sec),tzinfo=timezone.utc).timestamp()-off

def _parse(line):
    line=line.strip()
    if not line or line[0]=="#": return None
    try:
        if "," in line and not line.startswith('"'):
            p=next(csv.reader([line]))
            if len(p)<6: return None
            rp=p[4].strip('"').split(); ts=_clf_ts(p[3].strip("[]"))
            return sp.Ev(ts,rp[1].split("?")[0] if len(rp)>1 else "/",
                         rp[0] if rp else "GET",int(p[5]),p[0].strip(),
                         random.gauss(120,50),(time.time()-ts)>sp.LT)
        m=_LN.match(line)
        if not m: return None
        ts=_clf_ts(m["ts"]); rp=m["req"].split()
        return sp.Ev(ts,rp[1].split("?")[0] if len(rp)>1 else "/",
                     rp[0] if rp else "GET",int(m["st"]),m["ip"],
                     random.gauss(120,50),(time.time()-ts)>sp.LT)
    except: return None

def _gen():
    t=time.time(); dt=datetime.fromtimestamp(t,tz=timezone.utc)
    return (f'{random.choice(_IP)} - - [{dt:%d/%b/%Y:%H:%M:%S +0000}] '
            f'"{random.choice(["GET"]*7+["POST","POST","PUT"])} {random.choice(_EP)} HTTP/1.1" '
            f'{random.choice([200]*8+[201,301,400,401,404,429,500,503])} {random.randint(200,50000)}')

async def _sample(qs,stop,rate):
    while not stop.is_set():
        ev=_parse(_gen())
        if ev: await qs[sp.part(ev.ep)].put(ev)
        await asyncio.sleep(1/rate)

async def _replay(path,qs,stop,speedup):
    prev=None
    with open(path,errors="replace") as f:
        for ln in f:
            if stop.is_set(): break
            if ln.strip().lower()[:2] in ("ip","#,"): continue
            ev=_parse(ln)
            if ev is None: continue
            if prev and 0<(ev.ts-prev)/speedup<5: await asyncio.sleep((ev.ts-prev)/speedup)
            prev=ev.ts; await qs[sp.part(ev.ep)].put(ev)
    stop.set()

async def _tail(path,qs,stop):
    with open(path,errors="replace") as f:
        f.seek(0,2)
        while not stop.is_set():
            ln=f.readline()
            if not ln: await asyncio.sleep(0.05);continue
            ev=_parse(ln)
            if ev: await qs[sp.part(ev.ep)].put(ev)

async def run(mode,path,rate,speedup):
    mx,gc=sp.load();rec=bool(mx)
    print(f"[{'RECOVERED' if rec else 'FRESH'}] {len(mx)} endpoints")
    lk=asyncio.Lock();qs=[asyncio.Queue(50_000) for _ in range(sp.P)]
    ws=[sp.Worker(i,qs[i],mx,lk,gc) for i in range(sp.P)]
    stop=asyncio.Event()
    signal.signal(signal.SIGINT,lambda *_:stop.set())
    t0=time.time()
    src={"sample":lambda:_sample(qs,stop,rate),"replay":lambda:_replay(path,qs,stop,speedup),
         "tail":lambda:_tail(path,qs,stop)}.get(mode if path or mode=="sample" else "sample")()
    ts=[asyncio.create_task(w.run()) for w in ws]+[asyncio.create_task(x) for x in [
        src,sp.late_inj(qs,stop),sp.snap_loop(mx,lk,gc,stop),sp.dash(mx,lk,gc,stop,ws,t0,rec)]]
    await stop.wait()
    for q in qs: await q.put(None)
    await asyncio.gather(*ts,return_exceptions=True)
    async with lk: sp.save(mx,gc)

if __name__=="__main__":
    a=argparse.ArgumentParser()
    a.add_argument("--file");a.add_argument("--mode",choices=["sample","replay","tail"],default="sample")
    a.add_argument("--rate",type=float,default=10);a.add_argument("--speedup",type=float,default=100)
    x=a.parse_args()
    asyncio.run(run(x.mode,x.file,x.rate,x.speedup))
