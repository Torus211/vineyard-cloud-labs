"""Adapted BI dashboard. Queries the real embedded ClickHouse over loopback."""
import os,json
from pathlib import Path
import numpy as np,pandas as pd
from dash import Dash,dcc,html,Input,Output,dash_table
import plotly.express as px
import plotly.graph_objects as go
from local_analytics import LocalAnalyticsClient

db=LocalAnalyticsClient()
prefix=os.getenv('DASH_PREFIX','/proxy/8050/')
app=Dash(__name__,requests_pathname_prefix=prefix,routes_pathname_prefix='/')
def read(sql):return pd.DataFrame(list(db.query(sql).named_results()))
weather=read("SELECT region_code,toYear(recorded_at) AS year,avg(temp_2m) AS avg_temp,sum(precipitation) AS total_precip FROM weather_fact FINAL WHERE recorded_at<'2025-01-01' GROUP BY region_code,year ORDER BY year,region_code")
forecast=read('SELECT * FROM yield_forecast FINAL')
regions=sorted(forecast.region_code.unique());varieties=sorted(forecast.variety.unique())
def graph(id):return dcc.Graph(id=id,config={'displaylogo':False})
app.layout=html.Div([
 html.H1('Vineyard Cloud Analytics'),
 html.P('Азарян А. А., МО41 · Cloud.ru Notebooks · согласованный самостоятельный стенд PostgreSQL → ClickHouse → BI'),
 html.P('Урожайность синтетическая. Эта панель заменяет Managed BI в адаптированной лабораторной.'),
 dcc.Tabs(id='tab',value='history',children=[dcc.Tab(label='Аналитика урожайности',value='history'),dcc.Tab(label='Поток и алерты',value='live')]),
 html.Div([
  html.Div([html.Label('Регион'),dcc.Dropdown(regions,regions,multi=True,id='regions')]),
  html.Div([html.Label('Сорт'),dcc.Dropdown(varieties,varieties,multi=True,id='varieties')]),
  html.Div([html.Label('Версия модели'),dcc.Dropdown(['vineyard_yield_catboost:v1','vineyard_yield_catboost:v2'],'vineyard_yield_catboost:v1',clearable=False,id='version')]),
  html.Div([html.Label('Период'),dcc.RangeSlider(min=2015,max=2024,step=1,value=[2015,2024],marks={x:str(x) for x in range(2015,2025)},id='years')])
 ],style={'display':'grid','gridTemplateColumns':'1fr 1fr','gap':'18px','margin':'20px 0'}),
 html.Div(id='kpi',style={'fontSize':'20px','padding':'14px','border':'1px solid #bbb'}),
 html.Div([graph('weather'),graph('precip'),graph('yield'),graph('heat'),graph('regions-chart'),graph('trend'),graph('scatter'),graph('versions')],id='history',style={'display':'grid','gridTemplateColumns':'1fr 1fr'}),
 html.Div([html.H2('Последние показания и обработка'),html.Div(id='live-kpi'),
  html.Div([graph('live-temp'),graph('live-yield'),graph('live-errors')],style={'display':'grid','gridTemplateColumns':'1fr 1fr'}),
  html.H3('Каскадный мониторинг'),html.P('Warning <5 °C; Critical <2 °C; Emergency <0 °C. Email/MAX — локальные тестовые сообщения; webhook — loopback HTTP.'),
  dash_table.DataTable(id='alerts',page_size=8,style_table={'overflowX':'auto'},style_cell={'textAlign':'left','fontFamily':'Arial','fontSize':13})
 ],id='live',style={'display':'none'}),
 dcc.Interval(id='tick',interval=5000,n_intervals=0)
],style={'maxWidth':'1320px','margin':'auto','padding':'24px','fontFamily':'Arial','color':'#202020','background':'white'})

@app.callback(Output('history','style'),Output('live','style'),Input('tab','value'))
def tabs(tab):return ({'display':'grid','gridTemplateColumns':'1fr 1fr'} if tab=='history' else {'display':'none'}, {'display':'block'} if tab=='live' else {'display':'none'})

@app.callback([Output(x,'figure') for x in ['weather','precip','yield','heat','regions-chart','trend','scatter','versions']]+[Output('kpi','children')],Input('regions','value'),Input('varieties','value'),Input('years','value'),Input('version','value'))
def historical(r,v,years,version):
 f=forecast[forecast.region_code.isin(r or []) & forecast.variety.isin(v or []) & forecast.year.between(*years)]
 w=weather[weather.region_code.isin(r or []) & weather.year.between(*years)]
 selected=f[f.model_version==version]
 if selected.empty:return [go.Figure() for _ in range(8)]+['Нет данных по выбранным фильтрам']
 avg=selected.groupby('variety',as_index=False).forecast_yield.mean()
 matrix=selected.pivot_table(index='variety',columns='region_code',values='forecast_yield',aggfunc='mean')
 ranking=selected.groupby('region_code',as_index=False).forecast_yield.mean().sort_values('forecast_yield')
 annual=selected.groupby(['year','region_code'],as_index=False).forecast_yield.mean()
 versions=f.groupby(['variety','model_version'],as_index=False).forecast_yield.mean()
 scatter=px.scatter(selected,x='sum_precip',y='forecast_yield',color='variety',title='Осадки × прогноз урожайности',labels={'sum_precip':'Осадки за вегетацию, мм','forecast_yield':'т/га'})
 for name,subset in selected.groupby('variety'):
  if subset.sum_precip.nunique()>1:
   a,b=np.polyfit(subset.sum_precip,subset.forecast_yield,1);xs=np.linspace(subset.sum_precip.min(),subset.sum_precip.max(),20)
   scatter.add_trace(go.Scatter(x=xs,y=a*xs+b,mode='lines',name=name+' тренд',showlegend=False))
 figures=[px.line(w,x='year',y='avg_temp',color='region_code',markers=True,title='Динамика средней температуры, °C'),
  px.bar(w,x='year',y='total_precip',color='region_code',barmode='group',title='Годовая сумма осадков, мм'),
  px.bar(avg,x='variety',y='forecast_yield',title='Средний прогноз по сортам, т/га'),
  px.imshow(matrix,text_auto='.2f',aspect='auto',title='Тепловая карта: сорт × регион, т/га',color_continuous_scale='Greys'),
  px.bar(ranking,x='forecast_yield',y='region_code',orientation='h',title='Рейтинг регионов, т/га'),
  px.line(annual,x='year',y='forecast_yield',color='region_code',markers=True,title='Прогноз урожайности по годам, т/га'),scatter,
  px.bar(versions,x='variety',y='forecast_yield',color='model_version',barmode='group',title='Сравнение версий модели, т/га')]
 for fig in figures:fig.update_layout(template='plotly_white',height=370,font={'size':12},margin={'l':45,'r':15,'t':55,'b':55})
 return figures+[f'Прогнозов: {len(selected)} · Регионов: {selected.region_code.nunique()} · Средний прогноз: {selected.forecast_yield.mean():.2f} т/га']

@app.callback(Output('live-temp','figure'),Output('live-yield','figure'),Output('live-errors','figure'),Output('live-kpi','children'),Output('alerts','data'),Output('alerts','columns'),Input('tick','n_intervals'))
def live(n):
 try:
  data=read('SELECT * FROM realtime_predictions FINAL ORDER BY timestamp DESC LIMIT 1500')
  errors=read("SELECT error,count() AS errors FROM processing_errors FINAL WHERE failed_at>=now()-INTERVAL 24 HOUR GROUP BY error")
  count=int(read('SELECT count() AS count FROM realtime_predictions FINAL')['count'].iloc[0])
  if data.empty:return go.Figure(),go.Figure(),go.Figure(),'Ожидаются сообщения',[],[]
  data['timestamp']=pd.to_datetime(data.timestamp)
  latest=data.sort_values('timestamp').groupby('region_code',as_index=False).tail(1)
  temp=px.bar(latest,x='region_code',y='air_temp',color='region_code',title='Последняя температура, °C')
  trend=px.line(data.sort_values('timestamp'),x='timestamp',y='predicted_yield',color='region_code',title='Потоковый сценарный прогноз, т/га')
  err=px.bar(errors,x='error',y='errors',title='Ошибки обработки за 24 часа') if not errors.empty else go.Figure().update_layout(title='Ошибок пока нет')
  path=Path('/home/jovyan/vineyard-results/alerts.jsonl')
  alerts=[json.loads(s) for s in path.read_text().splitlines()[-20:]][::-1] if path.exists() else []
  cols=[{'name':k,'id':k} for k in ['timestamp','region','severity','temperature','channels']]
  for fig in [temp,trend,err]:fig.update_layout(template='plotly_white',height=360)
  return temp,trend,err,f'Обработано: {count} · Последнее измерение: {data.timestamp.max()} · Алертов в журнале: {len(alerts)}',alerts,cols
 except Exception as e:return go.Figure(),go.Figure(),go.Figure(),'Обновление: '+type(e).__name__,[],[]

if __name__=='__main__':app.run(host='127.0.0.1',port=8050,debug=False)
