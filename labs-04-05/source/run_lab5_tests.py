"""Background fault/scaling checks while the real 30-minute stream runs."""
import os,sys,json,time,uuid,threading,subprocess,random
from pathlib import Path
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor
import requests,pandas as pd
from flask import Flask,request,jsonify
from werkzeug.serving import make_server
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient,NewTopic
from local_analytics import LocalAnalyticsClient
import inference_app
import run_adapted_lab4 as s

ROOT=s.ROOT;RESULT=s.RESULT;client=LocalAnalyticsClient()
fault=ROOT/'model-unavailable'
original=inference_app.app.view_functions['predict']
def fault_wrapper():
 if fault.exists():return jsonify(error='controlled test: model unavailable'),503
 return original()
inference_app.app.view_functions['predict']=fault_wrapper

webhook=Flask('webhook-test')
@webhook.post('/notify')
def notify():
 with (RESULT/'webhook_received.jsonl').open('a') as f:f.write(json.dumps(request.get_json(),ensure_ascii=False)+'\n')
 return jsonify(accepted=True)
hook_server=make_server('127.0.0.1',8082,webhook,threaded=True)
threading.Thread(target=hook_server.serve_forever,daemon=True).start()

rules=[dict(level='Warning',threshold=5,channels=['email-test']),dict(level='Critical',threshold=2,channels=['email-test','MAX-test']),dict(level='Emergency',threshold=0,channels=['email-test','MAX-test','webhook-loopback'])]
(RESULT/'alert_rules.json').write_text(json.dumps(rules,ensure_ascii=False,indent=2))
stop_monitor=threading.Event();seen=set()
def monitor():
 while not stop_monitor.wait(2):
  try:
   rows=list(client.query("SELECT region_code,argMax(air_temp,timestamp) AS temp,argMax(event_id,timestamp) AS event FROM realtime_predictions FINAL WHERE timestamp>=now()-INTERVAL 5 MINUTE GROUP BY region_code").named_results())
   for row in rows:
    temperature=float(row['temp'])
    rule=rules[2] if temperature<0 else rules[1] if temperature<2 else rules[0] if temperature<5 else None
    if rule is None or (row['event'],rule['level']) in seen:continue
    seen.add((row['event'],rule['level']))
    alert=dict(timestamp=datetime.now(timezone.utc).isoformat(),region=row['region_code'],severity=rule['level'],temperature=temperature,channels=', '.join(rule['channels']),event_id=row['event'])
    with (RESULT/'alerts.jsonl').open('a') as f:f.write(json.dumps(alert,ensure_ascii=False)+'\n')
    out=RESULT/'notification-outbox';out.mkdir(exist_ok=True)
    key=str(uuid.uuid4())
    (out/(key+'.eml')).write_text('To: agronom@example.invalid\nSubject: Vineyard teaching alert '+rule['level']+'\n\n'+json.dumps(alert,ensure_ascii=False))
    if 'MAX-test' in rule['channels']:(out/(key+'-max.json')).write_text(json.dumps({'text':alert,'delivery':'local test only'},ensure_ascii=False))
    if 'webhook-loopback' in rule['channels']:
     response=requests.post('http://127.0.0.1:8082/notify',json=alert,timeout=10);response.raise_for_status()
  except Exception as e:
   with (RESULT/'monitor-errors.log').open('a') as f:f.write(repr(e)+'\n')
threading.Thread(target=monitor,daemon=True).start()

dashlog=(ROOT/'dashboard.log').open('w')
dashboard=subprocess.Popen([sys.executable,'/home/jovyan/dashboard_app.py'],env=os.environ.copy(),stdout=dashlog,stderr=subprocess.STDOUT)

def producer():return KafkaProducer(bootstrap_servers='127.0.0.1:9092',acks='all',value_serializer=lambda x:json.dumps(x).encode())
def event(region='anapa',temperature=18.):
 import telemetry_pipeline as tp
 data=tp.generate(region,random.Random(1),0)
 data['air_temp']=temperature;data['scenario']='controlled-threshold-test'
 return data

def background_checks():
 p=producer();notes={}
 for i,(region,temp) in enumerate([('anapa',4.),('rostov',1.),('stavropol',-1.)]):
  p.send('vineyard-telemetry',key=region.encode(),partition=i,value=event(region,temp)).get(timeout=20)
 p.flush();time.sleep(4)
 # Invalid fields exercise validation DLQ, independently of transport faults.
 bad=event();bad.pop('air_temp')
 p.send('vineyard-telemetry',partition=0,key=b'anapa',value=bad).get(timeout=20)
 time.sleep(3)
 before=int(client.query('SELECT count() FROM processing_errors FINAL').result_rows[0][0])
 fault.write_text('Controlled 60-second endpoint outage')
 began=time.monotonic()
 try:
  p.send('vineyard-telemetry',partition=0,key=b'anapa',value=event()).get(timeout=20)
  time.sleep(60)
 finally:fault.unlink(missing_ok=True)
 notes['endpoint_outage_seconds']=time.monotonic()-began
 time.sleep(7)
 notes['errors_before_outage']=before
 notes['errors_after_outage']=int(client.query('SELECT count() FROM processing_errors FINAL').result_rows[0][0])
 assert notes['errors_after_outage']>before,notes
 notes['model_recovery_http']=requests.get('http://127.0.0.1:8080/health',timeout=10).status_code
 admin=KafkaAdminClient(bootstrap_servers='127.0.0.1:9092')
 if 'vineyard-benchmark' not in admin.list_topics():admin.create_topics([NewTopic('vineyard-benchmark',num_partitions=5,replication_factor=1)])
 admin.close()
 # Both groups consume the same finite burst. Rate is measured over active processing,
 # excluding the assigned wait for the benchmark process to exit.
 for i in range(150):
  data=event(['anapa','rostov','stavropol','simferopol','derbent'][i%5]);data['scenario']='benchmark'
  p.send('vineyard-benchmark',partition=i%5,key=data['region'].encode(),value=data)
 p.flush(timeout=20)
 notes['benchmarks']=[]
 for count in [1,2]:
  env=os.environ.copy();env['KAFKA_TOPIC']='vineyard-benchmark';group='benchmark-'+str(count)+'-'+uuid.uuid4().hex[:6]
  procs=[];paths=[]
  for i in range(count):
   path=ROOT/f'benchmark-{count}-{i}.log';paths.append(path)
   procs.append(subprocess.Popen([sys.executable,'/home/jovyan/telemetry_pipeline.py','consume','--duration','15','--group',group],env=env,stdout=path.open('w'),stderr=subprocess.STDOUT))
  for proc in procs:proc.wait(timeout=40)
  records=[];per_worker=[]
  for path in paths:
   got=[]
   for line in path.read_text().splitlines():
    try:
     rec=json.loads(line)
     if 'processed_at' in rec:got.append(rec);records.append(rec)
    except ValueError:pass
   per_worker.append(dict(events=len(got),partitions=sorted(set(x['partition'] for x in got))))
  times=[datetime.fromisoformat(x['processed_at']).timestamp() for x in records]
  elapsed=max(times)-min(times) if len(times)>1 else 0
  notes['benchmarks'].append(dict(consumers=count,processed=len(records),active_seconds=elapsed,active_messages_per_second=(len(records)-1)/elapsed if elapsed else 0,workers=per_worker,exit_codes=[x.returncode for x in procs]))
  assert len(records)==150,notes['benchmarks'][-1]
 p.close()
 notes['alerts']=[json.loads(x) for x in (RESULT/'alerts.jsonl').read_text().splitlines()]
 notes['webhooks']=[json.loads(x) for x in (RESULT/'webhook_received.jsonl').read_text().splitlines()]
 assert {'Warning','Critical','Emergency'} <= {x['severity'] for x in notes['alerts']}
 (RESULT/'lab5_checks.json').write_text(json.dumps(notes,ensure_ascii=False,indent=2))
 print('DLQ, cascade and scaling checks complete:',json.dumps(notes,ensure_ascii=False,default=str),flush=True)
 return notes

pool=ThreadPoolExecutor(max_workers=1)
checks_future=pool.submit(background_checks)
print('BI dashboard and monitoring started; DLQ/failure/scaling checks run in background.',flush=True)
