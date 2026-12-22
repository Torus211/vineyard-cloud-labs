import os,datetime,requests
from common import REGIONS,VARIETIES,response,connect
PHASES={'flowering':'цветение','ripening':'созревание','dormancy':'покой'}
def handler(event,context):
 q=event.get('queryStringParameters') or {};region=q.get('region','anapa'); variety=q.get('variety','Merlot');phase=q.get('phase','ripening')
 if region not in REGIONS:return response(400,{'error':'Unknown region'})
 if variety not in VARIETIES:return response(400,{'error':'Unknown variety'})
 if phase not in PHASES:return response(400,{'error':'Unknown phase'})
 try:
  temperature=float(q.get('temperature','0.3'))
  if temperature not in (0.3,0.7):raise ValueError('temperature must be 0.3 or 0.7')
  for field in ('temp','precip','wind','soil_temp'):
   if field in q:float(q[field])
 except ValueError:return response(400,{'error':'Invalid numeric parameter'})
 try:
  driver,pool=connect()
  try:
   rows=pool.execute_with_retries('DECLARE $region AS Utf8; SELECT * FROM weather_data WHERE region_code=$region ORDER BY recorded_at DESC LIMIT 1;',{'$region':region})[0].rows
   v=pool.execute_with_retries('DECLARE $name AS Utf8; SELECT * FROM varieties WHERE name=$name;',{'$name':variety})[0].rows[0]
  finally:pool.stop();driver.stop()
  if not rows:return response(404,{'error':'No weather data; collect it first'})
  weather=dict(rows[0]); stamp=weather['recorded_at']
  age=(datetime.datetime.now(datetime.timezone.utc)-stamp.replace(tzinfo=datetime.timezone.utc)).total_seconds()
  if age>86400:return response(409,{'error':'Weather is older than 24 hours; refresh it'})
  conditions={'temp':weather['temp_2m'],'precip':weather['precipitation'],'wind':weather['wind_speed'],'soil_temp':weather['soil_temp_0cm']}
  input_source='YDB latest observation'
  # Explicit manual mode supports the original lab example; database mode is default.
  if q.get('mode')=='manual':
   conditions.update({k:float(q[k]) for k in conditions if k in q});input_source='manual override'
  prompt=(f"Регион: {REGIONS[region][0]}. Сорт: {variety}. Фаза: {PHASES[phase]}. "
    f"Температура воздуха {conditions['temp']} °C, осадки за текущий интервал {conditions['precip']} мм, ветер {conditions['wind']} м/с, температура почвы {conditions['soil_temp']} °C. "
    f"Учебный справочник сорта: морозостойкость {v['frost_resistance']} °C, необходимая сумма активных температур {v['heat_sum_required']} °C, оптимум {v['optimal_temp_min']}–{v['optimal_temp_max']} °C, засухоустойчивость {v['drought_tolerance']}. "
    'Дай ровно 3 краткие рекомендации, всего не более 5 предложений. Учитывай фазу. Не выводи наличие болезней из одного погодного измерения, не назначай препараты и дозировки. Не считай осадки текущего интервала суточной суммой. Для полива предложи проверку влажности почвы.')
  token=context.token['access_token']
  r=requests.post('https://llm.api.cloud.yandex.net/foundationModels/v1/completion',headers={'Authorization':f'Bearer {token}'},json={'modelUri':f"gpt://{os.environ['FOLDER_ID']}/yandexgpt/latest",'completionOptions':{'stream':False,'temperature':temperature,'maxTokens':500},'messages':[{'role':'system','text':'Ты агроном-виноградарь, составляющий учебные рекомендации на русском языке.'},{'role':'user','text':prompt}]},timeout=40)
  r.raise_for_status(); result=r.json()['result']
  return response(200,{'region':REGIONS[region][0],'region_code':region,'variety':variety,'phase':PHASES[phase],'temperature':temperature,'conditions':conditions,'weather_recorded_at':stamp.isoformat(),'input_source':input_source,'model':'yandexgpt/latest','advice':result['alternatives'][0]['message']['text'],'usage':result.get('usage',{})})
 except Exception as e:
  print(type(e).__name__,str(e)[:400]);return response(502,{'error':'Advisor failed','detail':str(e)[:400]})
