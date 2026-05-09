
import asyncio, hashlib, json, random, signal, sys, time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

P,W,SNAP,SI,LT=4,5,Path("snap.json"),5.0,30.0
EPS=["/api/users","/api/orders","/api/products","/health","/api/auth","/api/search"]
IPS=[f"10.0.{b}.{c}" for b in range(4) for c in range(1,16)]
B,D,R,G,Y,C,M,Z,CLR="\033[1m","\033[2m","\033[31m","\033[32m","\033[33m","\033[36m","\033[35m","\033[0m","\033[2J\033[H"

@dataclass
class Ev:
    ts:float; ep:str; method:str; status:int; ip:str; lat:float; late:bool=False

class Bkt:
    __slots__=("mk","req","err","lat","ips")
    def __init__(s,mk): s.mk=mk;s.req=s.err=0;s.lat=0.0;s.ips=set()
    def to_d(s): return {"mk":s.mk,"req":s.req,"err":s.err,"lat":s.lat,"ips":list(s.ips)}
    @staticmethod
    def fr_d(d):
        b=Bkt(d["mk"]);b.req=d["req"];b.err=d["err"];b.lat=d["lat"];b.ips=set(d["ips"]);return b

class Mx:
    def __init__(s,ep): s.ep=ep;s.bk={};s.la=s.ld=s.tot=0
    def _mk(s,ts): return int(ts//60)*60
    def record(s,ev):
        mk=s._mk(ev.ts);now_mk=s._mk(time.time());old=now_mk-(W-1)*60
        if ev.late:
            if mk<old: s.ld+=1;return
            s.la+=1
        b=s.bk.setdefault(mk,Bkt(mk));b.req+=1
        if ev.status>=400: b.err+=1
        b.lat+=ev.lat;b.ips.add(ev.ip);s.tot+=1
        for k in [k for k in s.bk if k<old]: del s.bk[k]
    def rpm(s): b=s.bk.get(s._mk(time.time())-60);return b.req if b else 0
    def rps(s): mk=s._mk(time.time());return sum(b.req for k,b in s.bk.items() if k>=mk-(W-1)*60)/(W*60)
    def err(s): r=sum(b.req for b in s.bk.values());e=sum(b.err for b in s.bk.values());return e/r if r else 0
    def lat(s): r=sum(b.req for b in s.bk.values());l=sum(b.lat for b in s.bk.values());return l/r if r else 0
    def uip(s): return len(set().union(*(b.ips for b in s.bk.values()))) if s.bk else 0
    def to_d(s): return {"ep":s.ep,"bk":{str(k):v.to_d() for k,v in s.bk.items()},"la":s.la,"ld":s.ld,"tot":s.tot}
    @staticmethod
    def fr_d(d):
        m=Mx(d["ep"]);m.la=d["la"];m.ld=d["ld"];m.tot=d["tot"]
        m.bk={int(k):Bkt.fr_d(v) for k,v in d["bk"].items()};return m

def part(ep): return int(hashlib.md5(ep.encode()).hexdigest(),16)%P

def save(mx,gc):
    t=SNAP.with_suffix(".tmp")
    t.write_text(json.dumps({"t":time.time(),"gc":gc,"ep":{e:m.to_d() for e,m in mx.items()}}))
    t.replace(SNAP)

def load():
    if not SNAP.exists(): return {},{"ing":0,"late":0,"snaps":0}
    try: d=json.loads(SNAP.read_text());return {e:Mx.fr_d(v) for e,v in d["ep"].items()},d.get("gc",{})
    except: return {},{"ing":0,"late":0,"snaps":0}

class Worker:
    def __init__(s,pid,q,mx,lk,gc): s.pid=pid;s.q=q;s.mx=mx;s.lk=lk;s.gc=gc;s.n=0
    async def run(s):
        while (ev:=await s.q.get()) is not None:
            async with s.lk:
                s.mx.setdefault(ev.ep,Mx(ev.ep)).record(ev)
                s.gc["ing"]=s.gc.get("ing",0)+1
                if ev.late: s.gc["late"]=s.gc.get("late",0)+1
            s.n+=1;s.q.task_done()
        s.q.task_done()

def mke(ts=None,ep=None):
    ep=ep or random.choice(EPS);t=ts or time.time()
    return Ev(t,ep,random.choice(["GET","POST","PUT","DELETE"]),
              random.choice([200]*6+[201,400,404,429,500,503]),
              random.choice(IPS),max(1.,random.gauss(120,60)),(time.time()-t)>LT)

async def producer(qs,stop):
    while not stop.is_set():
        ep=random.choice(EPS);await qs[part(ep)].put(mke(ep=ep))
        await asyncio.sleep(random.expovariate(10))

async def tail_prod(path,qs,stop):
    with open(path) as f:
        f.seek(0,2)
        while not stop.is_set():
            ln=f.readline()
            if not ln: await asyncio.sleep(0.05);continue
            try:
                p=ln.strip().split(",")
                ev=Ev(float(p[0]),p[1],p[2],int(p[3]),p[4],float(p[5]),(time.time()-float(p[0]))>LT)
                await qs[part(ev.ep)].put(ev)
            except: pass

async def snap_loop(mx,lk,gc,stop):
    while not stop.is_set():
        await asyncio.sleep(SI)
        async with lk: save(mx,gc);gc["snaps"]=gc.get("snaps",0)+1

async def late_inj(qs,stop):
    await asyncio.sleep(5)
    while not stop.is_set():
        await asyncio.sleep(8)
        for dt in [45]*5+[400]*3:
            ep=random.choice(EPS);await qs[part(ep)].put(mke(ts=time.time()-dt,ep=ep))

async def dash(mx,lk,gc,stop,ws,t0,rec):
    fc=lambda r:(R if r>.1 else Y if r>.05 else G)+f"{r*100:5.1f}%"+Z
    br=lambda v,m:G+"█"*int(8*min(v,m)/max(m,1))+D+"░"*(8-int(8*min(v,m)/max(m,1)))+Z
    while not stop.is_set():
        await asyncio.sleep(1)
        async with lk: s=dict(mx);g=dict(gc)
        hdr=f"{CLR}{B}{C}╔{'═'*58}╗\n║  STREAM PROCESSOR  {Z}{D}{datetime.now():%H:%M:%S}  up={int(time.time()-t0)}s"
        hdr+=f"{(' '+M+'[RECOVERED]'+Z) if rec else ''}{B}{C}  ║\n╚{'═'*58}╝{Z}"
        rows=[hdr,"",
              f"  {B}Global{Z}  ing={G}{g.get('ing',0)}{Z}  late={Y}{g.get('late',0)}{Z}  snaps={C}{g.get('snaps',0)}{Z}","",
              f"  {B}Workers:{Z}  "+"  ".join(f"P{w.pid}:{G}{w.n}{Z}" for w in ws),"",
              B+f"  {'Endpoint':<22}{'RPM':>5}{'RPS':>6}  {'Err%':>6}{'Lat':>8}{'IPs':>5}{'↓':>5}{'✓':>5}"+Z,
              "  "+"─"*60]
        for ep in EPS:
            if ep not in s: continue
            m=s[ep]
            rows.append(f"  {ep:<22}{br(m.rpm(),60)}{m.rpm():>4.0f}{m.rps():>6.2f}  "
                        f"{fc(m.err())}{m.lat():>7.0f}ms{m.uip():>4}  {Y}{m.ld}{Z}  {G}{m.la}{Z}")
        rows+=["",f"  {D}Late>{LT}s → accept if in {W}-min window else drop | snap/{SI}s → {SNAP} (atomic){Z}",
               f"  {D}Ctrl+C to stop{Z}"]
        print("\n".join(rows),flush=True)

async def main(f=None):
    mx,gc=load();rec=bool(mx)
    print(f"[{'RECOVERED' if rec else 'FRESH'}] {len(mx)} endpoints, {gc.get('ing',0)} events")
    lk=asyncio.Lock();qs=[asyncio.Queue(10_000) for _ in range(P)]
    ws=[Worker(i,qs[i],mx,lk,gc) for i in range(P)]
    stop=asyncio.Event()
    signal.signal(signal.SIGINT,lambda *_:(stop.set(),None))
    t0=time.time()
    ts=[asyncio.create_task(w.run()) for w in ws]
    ts+=[asyncio.create_task(x) for x in [
        tail_prod(f,qs,stop) if f else producer(qs,stop),
        late_inj(qs,stop),snap_loop(mx,lk,gc,stop),dash(mx,lk,gc,stop,ws,t0,rec)]]
    await stop.wait()
    for q in qs: await q.put(None)
    await asyncio.gather(*ts,return_exceptions=True)
    async with lk: save(mx,gc)
    print("[DONE]")

if __name__=="__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv)>1 else None))
