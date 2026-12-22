"""Recheck incremental cursor after normalizing all source datetimes to UTC."""
import importlib,json
from datetime import datetime,timezone,timedelta
import requests,pandas as pd,psycopg2
from psycopg2.extras import execute_values
import local_analytics
importlib.reload(local_analytics)
import run_adapted_lab4 as s
c=local_analytics.LocalAnalyticsClient()
for table in ['weather_fact','weather_daily','etl_watermark','weather_dedup_test']:
 c.command('TRUNCATE TABLE vineyard_analytics.'+table)
with psycopg2.connect(s.os.environ['POSTGRES_DSN']) as pg:
 with pg.cursor() as cur:cur.execute("DELETE FROM weather_data WHERE source='simulated-live-fixture'")
loads=[s.load()]
stamp=datetime.now(timezone.utc).replace(microsecond=0)
def add(at):
 with psycopg2.connect(s.os.environ['POSTGRES_DSN']) as pg:
  with pg.cursor() as cur:
   execute_values(cur,'INSERT INTO weather_data(region_code,region_name,recorded_at,temp_2m,precipitation,wind_speed,soil_temp_0cm,source) VALUES %s ON CONFLICT DO NOTHING',[(code,s.names[code],at,17.,0.,3.,15.,'simulated-live-fixture') for code in s.names])
add(stamp);loads.extend([s.load(),s.load()]);add(stamp+timedelta(seconds=1));fourth=s.load()
assert [x['rows_loaded'] for x in loads]==[18265,5,0],loads
assert fourth['rows_loaded']==5,fourth
c.command('SYSTEM STOP MERGES vineyard_analytics.weather_dedup_test')
c.command(s.copy);c.command(s.copy)
before=int(c.query('SELECT count() FROM weather_dedup_test').result_rows[0][0]);logical=int(c.query('SELECT count() FROM weather_dedup_test FINAL').result_rows[0][0])
c.command('SYSTEM START MERGES vineyard_analytics.weather_dedup_test');c.command('OPTIMIZE TABLE vineyard_analytics.weather_dedup_test FINAL')
after=int(c.query('SELECT count() FROM weather_dedup_test').result_rows[0][0])
assert (before,logical,after)==(70,35,35)
for name,sql in s.queries.items():
 rows=list(c.query(sql).named_results());pd.DataFrame(rows).to_csv(s.RESULT/f'{name}.csv',index=False)
 (s.RESULT/f'{name}.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
counts=requests.get('http://127.0.0.1:8081/etl/status',timeout=15).json()
assert counts['weather_fact']==18275,counts
metrics=dict(postgres_initial=18265,incremental_runs=loads,post_watermark_new_rows=fourth,dedup_physical_before=before,dedup_final=logical,dedup_physical_after=after,counts=counts,
 watermark=list(c.query('SELECT * FROM etl_watermark FINAL').named_results()),timezone='UTC; aware PostgreSQL datetimes converted before JSON serialization',adaptation=s.metrics['adaptation'])
(s.RESULT/'lab4_results.json').write_text(json.dumps(metrics,ensure_ascii=False,indent=2,default=str))
print(json.dumps(metrics,ensure_ascii=False,indent=2,default=str),flush=True)
