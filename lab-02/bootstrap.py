from common import REGIONS,VARIETIES,TYPES,connect,params_query,response

def handler(event,context):
 driver,pool=connect()
 try:
  if event.get('action','inspect')=='init':
   ddl=["CREATE TABLE IF NOT EXISTS weather_data (region_code Utf8 NOT NULL, region_name Utf8, recorded_at Datetime NOT NULL, temp_2m Double, feels_like Double, humidity Double, pressure_mm Double, wind_speed Double, wind_dir Utf8, condition Utf8, precipitation Double, soil_temp_0cm Double, source Utf8 NOT NULL, PRIMARY KEY (region_code,recorded_at,source));", "CREATE TABLE IF NOT EXISTS regions (region_code Utf8,region_name Utf8,lat Double,lon Double,PRIMARY KEY(region_code));", "CREATE TABLE IF NOT EXISTS varieties (name Utf8,frost_resistance Int32,heat_sum_required Int32,optimal_temp_min Double,optimal_temp_max Double,drought_tolerance Utf8,PRIMARY KEY(name));"]
   for sql in ddl:pool.execute_with_retries(sql)
   for code,(name,lat,lon) in REGIONS.items():
    r={'region_code':code,'region_name':name,'lat':lat,'lon':lon};q,p=params_query('UPSERT','regions',r,{'region_code':'Utf8','region_name':'Utf8','lat':'Double','lon':'Double'});pool.execute_with_retries(q,p)
   types={'name':'Utf8','frost_resistance':'Int32','heat_sum_required':'Int32','optimal_temp_min':'Double','optimal_temp_max':'Double','drought_tolerance':'Utf8'}
   for name,values in VARIETIES.items():
    r=dict(zip(types,[name,*values]));q,p=params_query('UPSERT','varieties',r,types);pool.execute_with_retries(q,p)
  if event.get("action")=="import":
   for record in event["records"]:
    q,p=params_query("UPSERT","weather_data",record,TYPES);pool.execute_with_retries(q,p)
  out={}
  for table in ('regions','varieties','weather_data'):
   result=pool.execute_with_retries('SELECT * FROM '+table+';')
   out[table]=[dict(row) for row in result[0].rows]
  return response(200,out)
 finally:pool.stop();driver.stop()
