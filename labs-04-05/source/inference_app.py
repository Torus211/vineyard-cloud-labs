"""CPU inference. Seasonal features are required; instantaneous telemetry is not a season."""
import json, os, math, time
from pathlib import Path
import pandas as pd
from catboost import CatBoostRegressor
from flask import Flask, request, jsonify

app = Flask(__name__)
model = CatBoostRegressor()
model.load_model(os.environ.get('MODEL_PATH', 'catboost_model.cbm'))
meta = json.loads(Path(os.environ.get('METADATA_PATH', 'metadata.json')).read_text())
features = meta['features']

@app.get('/health')
def health():
    return jsonify(status='ok', model='vineyard_yield_catboost', version='1')

@app.post('/predict')
def predict():
    t0 = time.perf_counter()
    payload = request.get_json()
    records = payload.get('instances') if isinstance(payload, dict) else None
    if not isinstance(records, list) or not 1 <= len(records) <= 1000:
        return jsonify(error='instances must contain 1..1000 feature records'), 400
    for row in records:
        if not isinstance(row, dict) or any(k not in row for k in features):
            return jsonify(error='missing model features'), 400
        for name in features:
            value = row[name]
            if name in meta['cat_features']:
                if not isinstance(value, str) or not value:
                    return jsonify(error=f'invalid category: {name}'), 400
            elif not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value):
                return jsonify(error=f'invalid numeric feature: {name}'), 400
    y = model.predict(pd.DataFrame(records)[features])
    return jsonify(predictions=y.tolist(), model_version='1', latency_ms=(time.perf_counter()-t0)*1000)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.getenv('PORT', '8080')))
