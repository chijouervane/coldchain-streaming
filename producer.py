"""Synthetic independent sensor / door feeds. Rate is per process."""
import argparse, json, random, time, uuid
from datetime import datetime, timezone, timedelta
from confluent_kafka import Producer

def utc(delta=0):
    return (datetime.now(timezone.utc)+timedelta(seconds=delta)).isoformat(timespec='milliseconds')

def make_event(source, rng, fault='normal'):
    site = rng.choice(['S01','S02','S03','S04'])
    event = {'schema_version':1, 'event_id':str(uuid.uuid4()), 'site_id':site, 'event_time':utc(-60 if fault=='late' else 0)}
    if source=='sensors':
        event.update(temp_c=round(rng.uniform(0, 9),2), device_id=site+'-T1')
    else:
        event.update(door_open=rng.random()<.30, door_id=site+'-D1')
    if fault=='invalid': event.pop('site_id')
    return event

def main():
    p=argparse.ArgumentParser(); p.add_argument('--source', choices=['sensors','doors'],default='sensors'); p.add_argument('--rate', type=float,default=5); p.add_argument('--seconds',type=int,default=120); p.add_argument('--faults',action='store_true'); p.add_argument('--seed',type=int,default=42); p.add_argument('--fixture',action='store_true'); a=p.parse_args()
    if a.rate<=0 or a.seconds<=0: p.error('rate and seconds must be positive')
    rng=random.Random(a.seed); prod=Producer({'bootstrap.servers':'kafka:9092','enable.idempotence':True,'acks':'all'}); counts={'ok':0,'failed':0}
    def delivered(err,msg): counts['failed' if err else 'ok']+=1
    def send(e, source):
        payload=e if isinstance(e,str) else json.dumps(e); key='unknown' if isinstance(e,str) else e.get('site_id','unknown')
        while True:
            try: prod.produce('coldchain.'+source,key=key,value=payload,callback=delivered); break
            except BufferError: prod.poll(.1)
        prod.poll(0)
    if a.fixture:
        base={'schema_version':1,'site_id':'S01','event_time':utc()}; prefix=uuid.uuid4().hex
        ev=lambda i,**kw: dict(base,event_id=prefix+str(i),**kw)
        first=ev(1,temp_c=7.0,device_id='S01-T1'); send(first,'sensors'); send(first,'sensors')
        send(ev(2,temp_c=2.0,device_id='S01-T1'),'sensors'); send(ev(3,door_open=True,door_id='S01-D1'),'doors'); send(ev(4,door_open=False,door_id='S01-D1'),'doors')
        send(ev(5,temp_c=999.0,device_id='S01-T1'),'sensors'); send(dict(ev(6,temp_c=3.0,device_id='S01-T1'),site_id='UNKNOWN'),'sensors'); send('{broken','sensors')
    else:
        start=time.monotonic(); i=0
        while time.monotonic()-start<a.seconds:
            fault=rng.choices(['normal','invalid','late','duplicate'],[90,4,4,2])[0] if a.faults else 'normal'
            e=make_event(a.source,rng,fault); send(e,a.source)
            if fault=='duplicate': send(e,a.source)
            i+=1; time.sleep(max(0,start+i/a.rate-time.monotonic()))
    remaining=prod.flush(30); print('delivery',counts,'remaining',remaining)
    if remaining or counts['failed']: raise SystemExit(1)
if __name__=='__main__': main()
