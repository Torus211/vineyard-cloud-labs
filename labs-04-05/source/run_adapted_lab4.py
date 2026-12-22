import os,json,time,threading,sys,subprocess
from pathlib import Path
from datetime import datetime,timezone,timedelta
import pandas as pd, numpy as np, requests, psycopg2
from psycopg2.extras import execute_values
from werkzeug.serving import make_server
import bootstrap_adapted as lab
from local_analytics import LocalAnalyticsClient
import etl_app

ROOT=lab.ROOT;RESULT=lab.RESULT;client=LocalAnalyticsClient()
lab.analytics.query('SET output_format_json_quote_64bit_integers=0')
names={'anapa':'Краснодарский край','rostov':'Ростовская область','stavropol':'Ставропольский край','simferopol':'Республика Крым','derbent':'Республика Дагестан'}
daily=pd.read_csv(RESULT/'daily_weather.csv')
records=[(r.region_code,names[r.region_code],pd.Timestamp(r.date,tz='UTC').to_pydatetime(),float(r.temp_avg),float(r.precipitation_sum),float(r.wind_speed_10m_max),float(r.soil_temperature_0_to_7cm_mean),'open-meteo-archive-daily') for r in daily.itertuples()]
with psycopg2.connect(os.environ['POSTGRES_DSN']) as pg:
 with pg.cursor() as cur:
  execute_values(cur,'INSERT INTO weather_data(region_code,region_name,recorded_at,temp_2m,precipitation,wind_speed,soil_temp_0cm,source) VALUES %s ON CONFLICT DO NOTHING',records,page_size=1000)
  cur.execute('SELECT count(*) FROM weather_data');pg_count=cur.fetchone()[0]
etl_server=make_server('127.0.0.1',8081,etl_app.app,threaded=True)
threading.Thread(target=etl_server.serve_forever,daemon=True).start()
def load():
 r=requests.get('http://127.0.0.1:8081/etl/weather',params={'batch_size':5000},timeout=120);r.raise_for_status();return r.json()
loads=[load()]
stamp=datetime.now(timezone.utc).replace(microsecond=0)
with psycopg2.connect(os.environ['POSTGRES_DSN']) as pg:
 with pg.cursor() as cur:
  execute_values(cur,'INSERT INTO weather_data(region_code,region_name,recorded_at,temp_2m,precipitation,wind_speed,soil_temp_0cm,source) VALUES %s ON CONFLICT DO NOTHING',[(c,names[c],stamp,17.,0.,3.,15.,'simulated-live-fixture') for c in names])
loads.extend([load(),load()])
print('Incremental ETL:',loads,flush=True)

forecast=pd.read_csv(RESULT/'forecasts.csv')
for version in [1,2]:
 rows=[[r.region_code,r.variety,int(r.year),float(getattr(r,f'forecast_v{version}')),float(r.sum_precip),f'vineyard_yield_catboost:v{version}'] for r in forecast.itertuples()]
 client.insert('yield_forecast',rows,['region_code','variety','year','forecast_yield','sum_precip','model_version'])
client.insert('varieties_dim',[
 ['Cabernet Sauvignon','Красный',-22,2900,'Средняя',155],['Merlot','Красный',-22,2700,'Средняя',158],
 ['Riesling','Белый',-24,2500,'Низкая',155],['Chardonnay','Белый',-20,2600,'Низкая',140],['Pinot Noir','Красный',-22,2400,'Низкая',145]],
 ['name','type','frost_resistance','heat_sum_required','drought_tolerance','maturation_days'])

client.command('CREATE TABLE IF NOT EXISTS vineyard_analytics.weather_dedup_test AS vineyard_analytics.weather_fact ENGINE=ReplacingMergeTree(loaded_at) ORDER BY(region_code,recorded_at,source)')
client.command('SYSTEM STOP MERGES vineyard_analytics.weather_dedup_test')
copy="INSERT INTO vineyard_analytics.weather_dedup_test SELECT * FROM vineyard_analytics.weather_fact FINAL WHERE recorded_at >= '2024-12-25' AND recorded_at < '2025-01-01'"
client.command(copy);client.command(copy)
before=int(client.query('SELECT count() FROM weather_dedup_test').result_rows[0][0])
logical=int(client.query('SELECT count() FROM weather_dedup_test FINAL').result_rows[0][0])
client.command('SYSTEM START MERGES vineyard_analytics.weather_dedup_test')
client.command('OPTIMIZE TABLE vineyard_analytics.weather_dedup_test FINAL')
after=int(client.query('SELECT count() FROM weather_dedup_test').result_rows[0][0])
assert before==70 and logical==35 and after==35,(before,logical,after)

queries={
 'weather_yearly':"SELECT region_code,toYear(recorded_at) AS year,avg(temp_2m) AS avg_temp,sum(precipitation) AS total_precip FROM weather_fact FINAL WHERE recorded_at<'2025-01-01' GROUP BY region_code,year ORDER BY year,region_code",
 'forecast_all':'SELECT * FROM yield_forecast FINAL ORDER BY year,region_code,variety,model_version',
 'varieties':'SELECT * FROM varieties_dim ORDER BY name',
 'weather_daily':'SELECT * FROM weather_daily_read WHERE day<\'2025-01-01\' ORDER BY day,region_code',
 'join':"SELECT f.variety,d.type,d.heat_sum_required,avg(f.forecast_yield) AS mean_yield FROM yield_forecast AS f FINAL JOIN varieties_dim AS d ON f.variety=d.name WHERE f.model_version='vineyard_yield_catboost:v1' GROUP BY f.variety,d.type,d.heat_sum_required ORDER BY mean_yield DESC",
 'drop_15':"WITH history AS (SELECT region_code,variety,model_version,year,forecast_yield,lagInFrame(toNullable(forecast_yield),1,NULL) OVER(PARTITION BY region_code,variety,model_version ORDER BY year ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS prev FROM yield_forecast FINAL) SELECT *,100*(forecast_yield-prev)/nullIf(prev,0) AS delta_percent FROM history WHERE year=2024 AND model_version='vineyard_yield_catboost:v1' AND delta_percent < -15 ORDER BY delta_percent"
}
for name,sql in queries.items():
 rows=list(client.query(sql).named_results());pd.DataFrame(rows).to_csv(RESULT/f'{name}.csv',index=False)
 (RESULT/f'{name}.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
counts=requests.get('http://127.0.0.1:8081/etl/status',timeout=15).json()
assert counts=={'weather_fact':18270,'yield_forecast':500},counts
metrics=dict(postgres_initial=pg_count,incremental_runs=loads,dedup_physical_before=before,dedup_final=logical,dedup_physical_after=after,counts=counts,
             watermark=list(client.query('SELECT * FROM etl_watermark FINAL').named_results()),
             adaptation='PostgreSQL16 + ClickHouse26.9 via chDB + Redis + Kafka4.0 are self-hosted in Cloud.ru Notebooks; not Managed services')
(RESULT/'lab4_results.json').write_text(json.dumps(metrics,ensure_ascii=False,indent=2,default=str))
print(json.dumps(metrics,ensure_ascii=False,indent=2,default=str),flush=True)

lab.kafka_future.result(timeout=120)
jobs={}
def job(name,args):
 output=(ROOT/(name+'.log')).open('w')
 jobs[name]=subprocess.Popen([sys.executable,'/home/jovyan/telemetry_pipeline.py',*args],env=os.environ.copy(),stdout=output,stderr=subprocess.STDOUT)
 return jobs[name].pid
job('consumer-1',['consume','--duration','1900','--group','vineyard-live'])
job('consumer-2',['consume','--duration','1900','--group','vineyard-live'])
job('dlq-inspector',['inspect','--duration','1900','--group','vineyard-dlq-inspector'])
job('simulator',['simulate','--duration','1800','--interval','10','--anomaly-probability','.1','--anomaly-type','mixed'])
(RESULT/'stream_start.json').write_text(json.dumps({'started_at':datetime.now(timezone.utc).isoformat(),'duration_seconds':1800,'pids':{k:v.pid for k,v in jobs.items()}},indent=2))
print('30-minute streaming test started:',{k:v.pid for k,v in jobs.items()},flush=True)
