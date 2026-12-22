"""Incremental PostgreSQL -> ClickHouse ETL for the laboratory project."""
import os
import threading
from datetime import datetime, timezone

import clickhouse_connect
import psycopg2
from flask import Flask, jsonify, request

app = Flask(__name__)
lock = threading.Lock()
COLUMNS = ['region_code', 'region_name', 'recorded_at', 'temp_2m',
           'precipitation', 'wind_speed', 'soil_temp', 'source']


def ch_client():
    if os.getenv('LOCAL_ANALYTICS')=='1':
        from local_analytics import LocalAnalyticsClient
        return LocalAnalyticsClient()
    return clickhouse_connect.get_client(
        host=os.environ['CLICKHOUSE_HOST'],
        port=int(os.environ.get('CLICKHOUSE_PORT', '8443')),
        username=os.environ['CLICKHOUSE_USER'],
        password=os.environ['CLICKHOUSE_PASSWORD'],
        database='vineyard_analytics', secure=True,
        **({'ca_cert': os.environ['CLICKHOUSE_CA']} if os.getenv('CLICKHOUSE_CA') else {}))


@app.get('/etl/weather')
def load_weather():
    # A single deployment instance prevents overlapping incremental jobs.
    if not lock.acquire(blocking=False):
        return jsonify(error='ETL already running'), 409
    try:
        ch = ch_client()
        state = ch.query("SELECT last_at,last_id FROM etl_watermark FINAL "
                         "WHERE pipeline='weather'").result_rows
        last_at, last_id = state[0] if state else (datetime(1970, 1, 1, tzinfo=timezone.utc), 0)
        batch_size = min(10000, max(1, int(request.args.get('batch_size', 5000))))
        with psycopg2.connect(os.environ['POSTGRES_DSN']) as pg:
            with pg.cursor() as cur:
                cur.execute('''SELECT id, region_code, region_name, recorded_at,
                    temp_2m, precipitation, wind_speed, soil_temp_0cm, source
                    FROM weather_data WHERE (recorded_at,id) > (%s,%s)
                    ORDER BY recorded_at,id''', (last_at, last_id))
                total = 0
                while rows := cur.fetchmany(batch_size):
                    # Missing measurements are rejected rather than replaced by zero.
                    if any(any(v is None for v in row[1:]) for row in rows):
                        raise ValueError('Missing source measurements')
                    ch.insert('weather_fact', [list(row[1:]) for row in rows], column_names=COLUMNS)
                    last_id, last_at = rows[-1][0], rows[-1][3]
                    # Checkpoint only after successful insertion.
                    ch.insert('etl_watermark', [['weather', last_at, last_id]],
                              column_names=['pipeline', 'last_at', 'last_id'])
                    total += len(rows)
        return jsonify(rows_loaded=total, last_at=last_at.isoformat(), last_id=last_id)
    finally:
        lock.release()


@app.get('/etl/status')
def status():
    ch = ch_client()
    return jsonify({table: int(ch.query(f'SELECT count() FROM {table} FINAL').result_rows[0][0])
                    for table in ['weather_fact', 'yield_forecast']})


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', 8080)))
