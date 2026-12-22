"""Loopback transport to the single chDB session in the adapted cloud lab."""
import os, json
from datetime import datetime,date,timezone
import requests
from types import SimpleNamespace

def serial(value):
    if isinstance(value,datetime):
        if value.tzinfo is not None:value=value.astimezone(timezone.utc)
        return value.strftime('%Y-%m-%d %H:%M:%S.%f')
    if isinstance(value,date):return value.isoformat()
    if hasattr(value,'item'):return value.item()
    raise TypeError(type(value).__name__)

class LocalAnalyticsClient:
    def __init__(self):self.endpoint=os.getenv('LOCAL_ANALYTICS_URL','http://127.0.0.1:8124/query')
    def query(self,sql):
        r=requests.post(self.endpoint,json={'sql':sql,'format':'JSONEachRow'},timeout=90)
        r.raise_for_status();rows=r.json()['rows']
        def typed(key,value):
            if key=='last_at' and isinstance(value,str):return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
            if key=='last_id':return int(value)
            return value
        return SimpleNamespace(result_rows=[[typed(k,v) for k,v in row.items()] for row in rows],named_results=lambda:iter(rows))
    def command(self,sql):
        r=requests.post(self.endpoint,json={'sql':sql,'format':'CSV'},timeout=90)
        r.raise_for_status();return r.json()
    def insert(self,table,data,column_names):
        if not data:return
        allowed={'weather_fact','etl_watermark','yield_forecast','varieties_dim','realtime_predictions','processing_errors'}
        if table not in allowed:raise ValueError('unknown table')
        lines='\n'.join(json.dumps(dict(zip(column_names,row)),default=serial,allow_nan=False) for row in data)
        self.command('INSERT INTO vineyard_analytics.'+table+' ('+','.join(column_names)+') FORMAT JSONEachRow\n'+lines)
    def close(self):pass
