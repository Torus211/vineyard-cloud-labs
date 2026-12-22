"""Run with broker.sh in another terminal. Output files go to results/."""
import json, time, uuid, math, os, threading
from pathlib import Path
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from functools import partial
from kafka import KafkaConsumer, KafkaProducer
from chdb import session
from datetime import datetime, timezone
out=Path('results')
out.mkdir(exist_ok=True)
run=uuid.uuid4().hex[:10]
topic='iot11-'+run
broker=os.getenv('BROKER','127.0.0.1:19192')
producer=KafkaProducer(bootstrap_servers=broker,acks='all')
consumer=KafkaConsumer(topic,bootstrap_servers=broker,group_id=topic,auto_offset_reset='earliest',
                       enable_auto_commit=False,consumer_timeout_ms=20000)
db=session.Session()
db.query('CREATE TABLE readings (ts UInt32, sensor String, c Float64) ENGINE=Memory')
sql=Path('windows.sql').read_text().strip()
def write(name,data):
    tmp=out/(name+'.tmp')
    tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2))
    tmp.replace(out/name)
def export():
    rows=[json.loads(x) for x in str(db.query(sql,'JSONEachRow')).splitlines()]
    data=dict(topic=topic,raw=received,windows=rows,alerts=alerts,rejected=rejected)
    write('data.json',data)
    (out/'index.html').write_text(Path('dashboard.html').read_text().replace('/*DATA*/null',json.dumps(data,ensure_ascii=False)))
    return rows
def simulate():
    base=int(time.time())//5*5
    for t in range(60):
        for i,s in enumerate(['A','B','C']):
            c=round(21+2*i+2*math.sin(t/7+i),1)
            if (t,s) in [(9,'A'),(41,'C')]: c=95
            if (t,s) in [(17,'B'),(18,'B'),(47,'C')]: c=33+t%3
            event=dict(ts=base+t,sensor=s,unit='F' if i==1 else 'C',value=round(c*1.8+32,2) if i==1 else c)
            producer.send(topic,json.dumps(event).encode(),key=s.encode())
        producer.flush()
        time.sleep(float(os.getenv('INTERVAL','1')))
    producer.close()
alerts=[];rejected=[];received=0
threading.Thread(target=simulate,daemon=True).start()
with (out/'raw.jsonl').open('wb') as raw:
    for msg in consumer:
        raw.write(msg.value+b'\n')
        received+=1
        e=json.loads(msg.value)
        t,s,c=e['ts'],e['sensor'],e['value']
        assert s in ('A','B','C') and isinstance(t,int) and e['unit'] in ['F','C']
        if e['unit']=='F': c=round((c-32)/1.8,2)
        if not -40<=c<=60: rejected.append(e)
        else:
            db.query(f"INSERT INTO readings VALUES ({t},'{s}',{float(c)})")
            if c>30:
                alerts.append(dict(ts=t,sensor=s,c=c))
                print('ALERT',s,c,flush=True)
        if received%15==0:
            raw.flush()
            rows=export()
            consumer.commit()
            if received==15 and os.getenv('LIVE'):
                server=ThreadingHTTPServer(('127.0.0.1',18111),partial(SimpleHTTPRequestHandler,directory=str(out)))
                threading.Thread(target=server.serve_forever,daemon=True).start()
                print('http://127.0.0.1:18111',flush=True)
        if received==180:break
consumer.close()
assert received==180 and len(rejected)==2 and len(alerts)==3
assert len(rows)==36 and sum(int(x['n']) for x in rows)==178
print(topic,received,len(rows),len(rejected),len(alerts))
