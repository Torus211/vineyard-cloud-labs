"""Kafka -> validated telemetry -> CPU inference -> ClickHouse + Redis.

Acknowledgement follows durable output. Redelivery is safe with ReplacingMergeTree
event_id keys and Redis SET. No credentials or notification recipients in source.
"""
import argparse, json, logging, math, os, random, time, uuid
from datetime import datetime, timezone
from pathlib import Path
import requests

REGIONS = ['anapa','rostov','stavropol','simferopol','derbent']
VARIETIES = ['Cabernet Sauvignon','Merlot','Riesling','Chardonnay','Pinot Noir']
TOPIC = os.getenv('KAFKA_TOPIC','vineyard-telemetry')
DLQ = os.getenv('KAFKA_DLQ','vineyard-dlq')
log = logging.getLogger('vineyard')

def kafka_config():
    if os.getenv('LOCAL_ANALYTICS')=='1':
        return dict(bootstrap_servers=['127.0.0.1:9092'],security_protocol='PLAINTEXT')
    cfg = dict(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'].split(','),
               security_protocol='SASL_SSL', sasl_mechanism=os.getenv('KAFKA_MECHANISM','SCRAM-SHA-512'),
               sasl_plain_username=os.environ['KAFKA_USERNAME'], sasl_plain_password=os.environ['KAFKA_PASSWORD'])
    if os.getenv('KAFKA_CA_FILE'): cfg['ssl_cafile'] = os.environ['KAFKA_CA_FILE']
    return cfg

def make_producer():
    from kafka import KafkaProducer
    return KafkaProducer(**kafka_config(),acks='all',retries=5,
                         value_serializer=lambda x:json.dumps(x,allow_nan=False).encode())

def make_consumer(topic, group):
    from kafka import KafkaConsumer
    # Raw bytes allow malformed JSON to be routed to DLQ instead of breaking poll().
    return KafkaConsumer(topic,**kafka_config(),group_id=group,auto_offset_reset='earliest',
                         enable_auto_commit=False,max_poll_records=50,max_poll_interval_ms=300000)

def validate(data):
    if not isinstance(data,dict): raise ValueError('object required')
    if data.get('region') not in REGIONS or data.get('variety') not in VARIETIES:
        raise ValueError('unknown region or variety')
    uuid.UUID(data['event_id'])
    dt = datetime.fromisoformat(data['timestamp'])
    if dt.tzinfo is None: raise ValueError('timezone required')
    limits={'air_temp':(-60,65),'soil_temp':(-40,75),'humidity':(0,100),
            'precipitation':(0,500),'wind_speed':(0,100)}
    for name,(low,high) in limits.items():
        v=data.get(name)
        if not isinstance(v,(int,float)) or isinstance(v,bool) or not math.isfinite(v) or not low<=v<=high:
            raise ValueError('invalid '+name)
    return dt.astimezone(timezone.utc)

def generate(region,rng,anomaly_probability,anomaly_type='mixed'):
    temp={'anapa':18.5,'rostov':17,'stavropol':16.5,'simferopol':19,'derbent':20.5}[region]+rng.uniform(-3,3)
    scenario='normal'
    if rng.random()<anomaly_probability:
        scenario=rng.choice(['frost','drought','yield_spike']) if anomaly_type=='mixed' else anomaly_type
        temp={'frost':rng.uniform(-5,1),'drought':rng.uniform(32,38),'yield_spike':temp}[scenario]
    result=dict(event_id=str(uuid.uuid4()),region=region,variety=rng.choice(VARIETIES),
                timestamp=datetime.now(timezone.utc).isoformat(),air_temp=round(temp,2),
                soil_temp=round(temp-rng.uniform(1,3),2),humidity=rng.randint(50,80),
                precipitation=0 if scenario=='drought' else round(rng.uniform(0,2),2),
                wind_speed=round(rng.uniform(1,8),2),scenario=scenario)
    if scenario=='yield_spike': result['test_yield_override']=15.0
    return result

def simulate(args):
    rng=random.Random(args.seed);p=make_producer();start=time.monotonic();count=0
    try:
        while time.monotonic()-start<args.duration:
            begin=time.monotonic()
            for region in REGIONS:
                data=generate(region,rng,args.anomaly_probability,args.anomaly_type)
                result=p.send(TOPIC,key=region.encode(),partition=REGIONS.index(region),value=data).get(timeout=30);count+=1
                print(json.dumps(dict(event_id=data['event_id'],partition=result.partition,
                                      offset=result.offset,scenario=data['scenario'])),flush=True)
            time.sleep(max(0,args.interval-(time.monotonic()-begin)))
    finally:
        p.flush(timeout=30);p.close()
        print(json.dumps(dict(sent=count,elapsed_seconds=time.monotonic()-start)),flush=True)

def clickhouse():
    if os.getenv('LOCAL_ANALYTICS')=='1':
        from local_analytics import LocalAnalyticsClient
        return LocalAnalyticsClient()
    import clickhouse_connect
    cfg=dict(host=os.environ['CLICKHOUSE_HOST'],port=int(os.getenv('CLICKHOUSE_PORT','8443')),
             username=os.environ['CLICKHOUSE_USER'],password=os.environ['CLICKHOUSE_PASSWORD'],
             database='vineyard_analytics',secure=True)
    if os.getenv('CLICKHOUSE_CA_FILE'):cfg['ca_cert']=os.environ['CLICKHOUSE_CA_FILE']
    return clickhouse_connect.get_client(**cfg)

def forecast_features(data,baseline):
    key=(data['region'],data['variety'])
    row=baseline[key].copy()
    # Explicit what-if estimate: replace one day in a 183-day seasonal baseline.
    # This is not an instantaneous measurement of the full growing season.
    row['avg_temp_veg']+=(data['air_temp']-row['avg_temp_veg'])/183
    row['soil_temp_avg']+=(data['soil_temp']-row['soil_temp_avg'])/183
    row['wind_avg']+=(data['wind_speed']-row['wind_avg'])/183
    row['sum_precip']=max(0,row['sum_precip']-row['sum_precip']/183+data['precipitation'])
    return row

def consume(args):
    import pandas as pd
    import redis
    from kafka.structs import TopicPartition,OffsetAndMetadata
    df=pd.read_csv(os.environ.get('DATASET_PATH','dataset.csv'))
    df=df[df.year==df.year.max()]
    names=json.loads(Path(os.getenv('METADATA_PATH','metadata.json')).read_text())['features']
    baseline={(r['region_code'],r['variety']):{n:r[n] for n in names} for r in df.to_dict('records')}
    ch=clickhouse()
    cache_config=dict(decode_responses=True,socket_connect_timeout=10,socket_timeout=10)
    if os.environ['REDIS_URL'].startswith('rediss:'):cache_config['ssl_cert_reqs']='required'
    cache=redis.Redis.from_url(os.environ['REDIS_URL'],**cache_config)
    c=make_consumer(TOPIC,args.group);p=make_producer();session=requests.Session()
    t0=time.monotonic();ok=bad=0
    try:
        while time.monotonic()-t0<args.duration:
            for tp,messages in c.poll(timeout_ms=1000).items():
                for msg in messages:
                    begin=time.perf_counter();stage='validation'
                    try:
                        data=json.loads(msg.value);stamp=validate(data)
                    except (ValueError,TypeError,KeyError) as error:
                        # Publish first, then acknowledge. Failure to publish keeps input uncommitted.
                        p.send(DLQ,key=msg.key,value=dict(source_topic=msg.topic,partition=msg.partition,
                               offset=msg.offset,error=str(error),stage=stage,
                               original=msg.value.decode('utf8',errors='replace'),
                               failed_at=datetime.now(timezone.utc).isoformat())).get(timeout=30)
                        bad+=1
                    else:
                        stage='inference';response=None;prediction=None;failure=None
                        for retry in range(3):
                            try:
                                response=session.post(os.environ['MODEL_ENDPOINT'],json={'instances':[forecast_features(data,baseline)]},timeout=20)
                                response.raise_for_status();prediction=response.json()['predictions'][0];break
                            except (requests.RequestException,ValueError,KeyError) as error:
                                failure=error
                                if retry==2: break
                                time.sleep(2**retry)
                        if prediction is None:
                            p.send(DLQ,key=msg.key,value=dict(source_topic=msg.topic,partition=msg.partition,
                                   offset=msg.offset,error=type(failure).__name__,stage=stage,
                                   original=msg.value.decode('utf8',errors='replace'),
                                   failed_at=datetime.now(timezone.utc).isoformat())).get(timeout=30)
                            c.commit({TopicPartition(msg.topic,msg.partition):OffsetAndMetadata(msg.offset+1,'')})
                            bad+=1
                            continue
                        version='v1'
                        if os.getenv('ALLOW_TEST_OVERRIDES')=='1' and data.get('scenario')=='yield_spike':
                            prediction=float(data['test_yield_override']);version='v1:test_injection'
                        processed=datetime.now(timezone.utc)
                        ch.insert('realtime_predictions',[[data['event_id'],data['region'],data['variety'],stamp,
                                  data['air_temp'],data['soil_temp'],data['humidity'],data['precipitation'],
                                  data['wind_speed'],prediction,version,processed]],
                                  column_names=['event_id','region_code','variety','timestamp','air_temp','soil_temp',
                                                'humidity','precipitation','wind_speed','predicted_yield','model_version','processed_at'])
                        cache.set('vineyard:latest:'+data['region'],json.dumps(dict(data,predicted_yield=prediction)),ex=3600)
                        ok+=1
                        severity='emergency' if data['air_temp']<0 else 'critical' if data['air_temp']<2 else 'warning' if data['air_temp']<5 else 'normal'
                        print(json.dumps(dict(event_id=data['event_id'],consumer=args.group,partition=msg.partition,
                                              offset=msg.offset,predicted_yield=prediction,severity=severity,
                                              processed_at=processed.isoformat(),processing_ms=(time.perf_counter()-begin)*1000)),flush=True)
                    c.commit({TopicPartition(msg.topic,msg.partition):OffsetAndMetadata(msg.offset+1,'')})
    finally:
        c.close();p.close();session.close();cache.close();ch.close()
        print(json.dumps(dict(processed=ok,dlq=bad,elapsed_seconds=time.monotonic()-t0)),flush=True)

def inspect_dlq(args):
    from kafka.structs import TopicPartition,OffsetAndMetadata
    ch=clickhouse();c=make_consumer(DLQ,args.group);start=time.monotonic();count=0
    try:
        while time.monotonic()-start<args.duration:
            for tp,messages in c.poll(timeout_ms=1000).items():
                for msg in messages:
                    data=json.loads(msg.value)
                    event_id=str(uuid.uuid5(uuid.NAMESPACE_URL,f'{data["source_topic"]}/{data["partition"]}/{data["offset"]}'))
                    ch.insert('processing_errors',[[event_id,data['original'],data['error'],datetime.now(timezone.utc)]],
                              column_names=['event_id','original_message','error','failed_at'])
                    c.commit({TopicPartition(msg.topic,msg.partition):OffsetAndMetadata(msg.offset+1,'')});count+=1
    finally:c.close();ch.close();print(json.dumps(dict(inspected=count)))

if __name__=='__main__':
    logging.basicConfig(level=logging.INFO)
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=['simulate','consume','inspect'])
    parser.add_argument('--duration',type=int,default=1800);parser.add_argument('--interval',type=float,default=10)
    parser.add_argument('--seed',type=int,default=42)
    parser.add_argument('--anomaly-probability',type=float,default=float(os.getenv('ANOMALY_PROBABILITY','.05')))
    parser.add_argument('--anomaly-type',choices=['mixed','frost','drought','yield_spike'],default=os.getenv('ANOMALY_TYPE','mixed'))
    parser.add_argument('--group',default='vineyard-consumers')
    args=parser.parse_args()
    {'simulate':simulate,'consume':consume,'inspect':inspect_dlq}[args.mode](args)
