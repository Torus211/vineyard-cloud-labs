"""Actual local processes inside Cloud.ru Notebooks, per approved adaptation."""
from pathlib import Path
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor
import json, os, threading, subprocess, time, tarfile, hashlib
import pandas as pd
import requests, chdb, pgserver, redislite
from chdb import session as chs
from flask import Flask,request,jsonify
from werkzeug.serving import make_server

HOME=Path('/home/jovyan');ROOT=HOME/'vineyard-adapted';ROOT.mkdir(exist_ok=True)
RESULT=HOME/'vineyard-results';RESULT.mkdir(exist_ok=True)
os.environ['LOCAL_ANALYTICS']='1'
os.environ['MODEL_ENDPOINT']='http://127.0.0.1:8080/predict'
os.environ['DATASET_PATH']=str(RESULT/'dataset.csv')
os.environ['METADATA_PATH']=str(RESULT/'metadata.json')
os.environ['ALLOW_TEST_OVERRIDES']='1'

analytics=chs.Session(str(ROOT/'clickhouse'))
analytics.query('SET max_threads=2')
analytics.query("SET date_time_input_format='best_effort'")
db_lock=threading.RLock()
web=Flask('local-clickhouse')
@web.post('/query')
def sql_query():
    payload=request.get_json()
    sql=payload['sql']
    if sql.strip().lower().startswith(('select','with','show','describe')) and 'format ' not in sql.lower():
        sql+=' FORMAT JSONEachRow'
    try:
        with db_lock:result=str(analytics.query(sql))
        return jsonify(rows=[json.loads(s) for s in result.splitlines() if s.strip()] if sql.strip().lower().startswith(('select','with','show','describe')) else [],raw=result)
    except Exception as e:return jsonify(error=str(e)),400

api=make_server('127.0.0.1',8124,web,threaded=True)
threading.Thread(target=api.serve_forever,daemon=True).start()
from local_analytics import LocalAnalyticsClient
client=LocalAnalyticsClient()
for stmt in (HOME/'warehouse.sql').read_text().split(';'):
    stmt=stmt.strip()
    # Trailing analytical SELECTs are run separately after loading.
    if stmt and 'CREATE ' in stmt.upper():client.command(stmt)
client.command('USE vineyard_analytics')

pg=pgserver.get_server(ROOT/'pgdata',cleanup_mode='stop')
os.environ['POSTGRES_DSN']=pg.get_uri()
import psycopg2
with psycopg2.connect(pg.get_uri()) as conn:
    with conn.cursor() as cur:
        cur.execute('''CREATE TABLE IF NOT EXISTS weather_data (
          id BIGSERIAL PRIMARY KEY, region_code TEXT NOT NULL, region_name TEXT NOT NULL,
          recorded_at TIMESTAMPTZ NOT NULL,temp_2m DOUBLE PRECISION NOT NULL,
          precipitation DOUBLE PRECISION NOT NULL,wind_speed DOUBLE PRECISION NOT NULL,
          soil_temp_0cm DOUBLE PRECISION NOT NULL,source TEXT NOT NULL,
          UNIQUE(region_code,recorded_at,source))''')
        daily=pd.read_csv(RESULT/'daily_weather.csv')
        print('Daily source columns:',daily.columns.tolist(),flush=True)

cache=redislite.Redis(str(ROOT/'redis.rdb'),serverconfig={'port':'6380','bind':'127.0.0.1'})
os.environ['REDIS_URL']='redis://127.0.0.1:6380/0'
print('Redis:',cache.ping(),'ClickHouse:',client.query('SELECT version()').result_rows,flush=True)
print('PostgreSQL:',pg.psql('SELECT version();'),flush=True)

def start_kafka():
    import jdk4py
    env=os.environ.copy();env['JAVA_HOME']=str(jdk4py.JAVA_HOME)
    env['KAFKA_HEAP_OPTS']='-Xms128m -Xmx256m'
    folder=ROOT/'kafka_2.13-4.0.0'
    if not folder.exists():
        url='https://archive.apache.org/dist/kafka/4.0.0/kafka_2.13-4.0.0.tgz'
        archive=ROOT/'kafka.tgz'
        print('Downloading official Apache Kafka distribution...',flush=True)
        with requests.get(url,stream=True,timeout=(20,120)) as response:
            response.raise_for_status()
            with archive.open('wb') as f:
                for chunk in response.iter_content(1024*1024):f.write(chunk)
        checksum=requests.get(url+'.sha512',timeout=30);checksum.raise_for_status()
        actual=hashlib.sha512(archive.read_bytes()).hexdigest()
        assert actual.lower() in ''.join(checksum.text.split()).lower()
        with tarfile.open(archive) as tf:tf.extractall(ROOT,filter='data')
    config=ROOT/'kafka.properties'
    config.write_text('''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
num.network.threads=2
num.io.threads=2
num.partitions=5
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=500
auto.create.topics.enable=false
log.retention.hours=24
log.dirs='''+str(ROOT/'kafka-data')+'\n')
    if not (ROOT/'kafka-data/meta.properties').exists():
        cid=subprocess.check_output([str(folder/'bin/kafka-storage.sh'),'random-uuid'],env=env,text=True).strip()
        subprocess.run([str(folder/'bin/kafka-storage.sh'),'format','-t',cid,'-c',str(config)],env=env,check=True)
    log=(ROOT/'kafka.log').open('w')
    process=subprocess.Popen([str(folder/'bin/kafka-server-start.sh'),str(config)],env=env,stdout=log,stderr=subprocess.STDOUT)
    from kafka.admin import KafkaAdminClient,NewTopic
    for _ in range(90):
        if process.poll() is not None:raise RuntimeError((ROOT/'kafka.log').read_text()[-8000:])
        try:
            admin=KafkaAdminClient(bootstrap_servers='127.0.0.1:9092',request_timeout_ms=5000)
            existing=admin.list_topics()
            topics=[NewTopic(n,num_partitions=p,replication_factor=1,topic_configs={'retention.ms':ret}) for n,p,ret in [('vineyard-telemetry',5,'86400000'),('vineyard-dlq',1,'604800000')] if n not in existing]
            if topics:admin.create_topics(topics)
            info=admin.describe_topics(['vineyard-telemetry','vineyard-dlq']);admin.close()
            print('Kafka ready:',json.dumps(info,default=str),flush=True)
            return process
        except Exception:time.sleep(1)
    raise TimeoutError('Kafka startup exceeded90 seconds')

pool=ThreadPoolExecutor(max_workers=1)
kafka_future=pool.submit(start_kafka)
print('Adapted services started. Kafka download/start continues in background.',flush=True)
