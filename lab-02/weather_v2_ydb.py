import os,json,datetime,concurrent.futures,requests,boto3
from common import REGIONS,TYPES,response,connect,params_query

def collect(code):
 name,lat,lon=REGIONS[code]
 fields='temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,surface_pressure,wind_speed_10m,wind_direction_10m'
 r=requests.get('https://api.open-meteo.com/v1/forecast',params={'latitude':lat,'longitude':lon,'current':fields,'hourly':'soil_temperature_0cm','forecast_days':1,'wind_speed_unit':'ms','timezone':'UTC'},timeout=20)
 r.raise_for_status(); raw=r.json(); c=raw['current']
 # Match the current observation hour to the hourly soil temperature.
 hour=c['time'][:13]+':00'; idx=raw['hourly']['time'].index(hour)
 angle=c['wind_direction_10m']; directions=['N','NNE','NE','ENE','E','ESE','SE','SSE','S','SSW','SW','WSW','W','WNW','NW','NNW']
 wmo=c['weather_code']; condition='Ясно' if wmo==0 else 'Облачность' if wmo<=3 else 'Туман' if wmo in (45,48) else 'Осадки'
 now=int(datetime.datetime.now(datetime.timezone.utc).timestamp())
 record={'region_code':code,'region_name':name,'recorded_at':now,'temp_2m':float(c['temperature_2m']),'feels_like':float(c['apparent_temperature']),'humidity':float(c['relative_humidity_2m']),'pressure_mm':round(c['surface_pressure']*0.750062,2),'wind_speed':float(c['wind_speed_10m']),'wind_dir':directions[round(angle/22.5)%16],'condition':condition,'precipitation':float(c['precipitation']),'soil_temp_0cm':float(raw['hourly']['soil_temperature_0cm'][idx]),'source':'openmeteo'}
 return record,raw

def collect_yandex(code):
 name,lat,lon=REGIONS[code]
 r=requests.get('https://api.weather.yandex.ru/v2/forecast',params={'lat':lat,'lon':lon,'lang':'ru_RU','limit':1},headers={'X-Yandex-Weather-Key':os.environ['YANDEX_WEATHER_API_KEY']},timeout=20)
 r.raise_for_status();raw=r.json();f=raw['fact']
 record={'region_code':code,'region_name':name,'recorded_at':int(datetime.datetime.now(datetime.timezone.utc).timestamp()),'temp_2m':float(f['temp']),'feels_like':float(f['feels_like']),'humidity':float(f['humidity']),'pressure_mm':float(f['pressure_mm']),'wind_speed':float(f['wind_speed']),'wind_dir':f['wind_dir'],'condition':f['condition'],'precipitation':f.get('prec_mm'),'soil_temp_0cm':f.get('soil_temp'),'source':'yandex'}
 return record,raw

def handler(event,context):
 q=event.get('queryStringParameters') or {}; region=q.get('region','all')
 if region!='all' and region not in REGIONS:return response(400,{'error':'Unknown region'})
 source=q.get('source','all')
 if source not in ('all','openmeteo','yandex'):return response(400,{'error':'Unknown source'})
 if source=='yandex' and not os.environ.get('YANDEX_WEATHER_API_KEY'):return response(503,{'error':'Yandex Weather API key is not configured'})
 selected=list(REGIONS) if region=='all' else [region]
 try:
  with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor: observations=list(executor.map(collect,selected))
  if source=='yandex':observations=[collect_yandex(code) for code in selected]
  elif source=='all' and os.environ.get('YANDEX_WEATHER_API_KEY'):observations += [collect_yandex(code) for code in selected]
  s3=boto3.client('s3',endpoint_url='https://storage.yandexcloud.net',aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'])
  driver,pool=connect(); results=[]
  try:
   for record,raw in observations:
    date=datetime.datetime.fromtimestamp(record['recorded_at'],datetime.timezone.utc).strftime('%Y-%m-%d')
    key=f"{record['region_code']}/{date}/{record['recorded_at']}-{record['source']}.json"
    s3.put_object(Bucket=os.environ['BUCKET_NAME'],Key=key,Body=json.dumps({'normalized':record,'provider_raw':raw},ensure_ascii=False).encode(),ContentType='application/json')
    query,params=params_query('UPSERT','weather_data',record,TYPES);pool.execute_with_retries(query,params)
    results.append({**record,'archive_key':key})
  finally:pool.stop();driver.stop()
  return response(200,{'collected':len(results),'saved_to_ydb':len(results),'saved_to_s3':len(results),'results':results,'unavailable_sources':[] if os.environ.get('YANDEX_WEATHER_API_KEY') or source=='openmeteo' else ['yandex: API key not configured']})
 except Exception as e:
  print(type(e).__name__,str(e)[:400])
  return response(502,{'error':'Collection or persistence failed','detail':str(e)[:400]})
