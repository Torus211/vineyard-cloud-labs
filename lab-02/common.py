import os,json,datetime,ydb
REGIONS={
 'anapa':('Краснодарский край',45.0,37.3),
 'rostov':('Ростовская обл.',47.2,39.7),
 'stavropol':('Ставропольский край',45.0,41.9),
 'simferopol':('Республика Крым',44.9,34.1),
 'derbent':('Республика Дагестан',42.1,48.3)}
VARIETIES={
 'Cabernet Sauvignon':(-22,2900,15.,25.,'medium'),
 'Merlot':(-20,2700,15.,25.,'high'),
 'Riesling':(-24,2500,14.,24.,'low'),
 'Chardonnay':(-22,2600,14.,24.,'medium'),
 'Pinot Noir':(-26,2400,13.,23.,'low')}
TYPES={'region_code':'Utf8','region_name':'Utf8','recorded_at':'Datetime','temp_2m':'Double','feels_like':'Double','humidity':'Double','pressure_mm':'Double','wind_speed':'Double','wind_dir':'Utf8','condition':'Utf8','precipitation':'Double','soil_temp_0cm':'Double','source':'Utf8'}
def response(code,data):
 return {'statusCode':code,'headers':{'Content-Type':'application/json; charset=utf-8'},'body':json.dumps(data,ensure_ascii=False,default=str)}
def connect(token=None):
 credentials=ydb.AccessTokenCredentials(token) if token else ydb.iam.MetadataUrlCredentials()
 driver=ydb.Driver(endpoint=os.environ['YDB_ENDPOINT'],database=os.environ['YDB_DATABASE'],credentials=credentials,root_certificates=ydb.load_ydb_root_certificate())
 driver.wait(timeout=10,fail_fast=True)
 return driver,ydb.QuerySessionPool(driver)
def params_query(operation,table,record,types):
 declarations='\n'.join(f'DECLARE ${k} AS {types[k]}{'?' if record[k] is None else ''};' for k in record)
 columns=', '.join(record); values=', '.join('$'+k for k in record)
 query=f'{declarations}\n{operation} INTO `{table}` ({columns}) VALUES ({values});'
 params={'$'+k:(v,ydb.OptionalType(getattr(ydb.PrimitiveType,types[k])) if v is None else getattr(ydb.PrimitiveType,types[k])) for k,v in record.items()}
 return query,params
