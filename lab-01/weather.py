import json
import math
import os
from datetime import datetime, timezone

import requests


WMO_CODES = {
    0: 'Ясно', 1: 'Преимущественно ясно', 2: 'Переменная облачность',
    3: 'Пасмурно', 45: 'Туман', 48: 'Изморозь', 51: 'Слабая морось',
    53: 'Морось', 55: 'Сильная морось', 56: 'Ледяная морось',
    57: 'Сильная ледяная морось', 61: 'Небольшой дождь', 63: 'Дождь',
    65: 'Сильный дождь', 66: 'Ледяной дождь', 67: 'Сильный ледяной дождь',
    71: 'Небольшой снег', 73: 'Снег', 75: 'Сильный снег', 77: 'Снежная крупа',
    80: 'Ливень', 81: 'Сильный ливень', 82: 'Очень сильный ливень',
    85: 'Снежный ливень', 86: 'Сильный снежный ливень', 95: 'Гроза',
    96: 'Гроза с градом', 99: 'Сильная гроза с градом',
}
YANDEX_CONDITIONS = {
    'clear': 'ясно', 'partly-cloudy': 'малооблачно',
    'cloudy': 'облачно с прояснениями', 'overcast': 'пасмурно',
    'drizzle': 'морось', 'light-rain': 'небольшой дождь', 'rain': 'дождь',
    'moderate-rain': 'умеренно сильный дождь', 'heavy-rain': 'сильный дождь',
    'continuous-heavy-rain': 'длительный сильный дождь', 'showers': 'ливень',
    'wet-snow': 'дождь со снегом', 'light-snow': 'небольшой снег',
    'snow': 'снег', 'snow-showers': 'снегопад', 'hail': 'град',
    'thunderstorm': 'гроза', 'thunderstorm-with-rain': 'дождь с грозой',
    'thunderstorm-with-hail': 'сильная гроза',
}


def reply(status, data):
    return {'statusCode': status,
            'headers': {'Content-Type': 'application/json; charset=utf-8',
                        'Access-Control-Allow-Origin': '*'},
            'body': json.dumps(data, ensure_ascii=False, indent=2)}


def get_json(url, **kwargs):
    response = requests.get(url, timeout=(3, 7), **kwargs)
    response.raise_for_status()
    return response.json()


def degrees_to_compass(deg):
    directions = ['N', 'NNE', 'NE', 'ENE', 'E', 'ESE', 'SE', 'SSE',
                  'S', 'SSW', 'SW', 'WSW', 'W', 'WNW', 'NW', 'NNW']
    return directions[math.floor(float(deg) / 22.5 + 0.5) % 16]


def geocode(city):
    data = get_json('https://geocoding-api.open-meteo.com/v1/search',
                    params={'name': city, 'count': 1, 'language': 'ru', 'format': 'json'})
    results = data.get('results', [])
    if not results:
        raise ValueError(f'Город "{city}" не найден.')
    return results[0]


def get_openmeteo_weather(lat, lon, days):
    data = get_json('https://api.open-meteo.com/v1/forecast', params={
        'latitude': lat, 'longitude': lon, 'timezone': 'auto',
        'wind_speed_unit': 'ms', 'forecast_days': days,
        'current': 'temperature_2m,relative_humidity_2m,apparent_temperature,'
                   'weather_code,wind_speed_10m,wind_direction_10m,surface_pressure',
        'daily': 'temperature_2m_max,temperature_2m_min,weather_code,precipitation_sum',
    })
    current = data['current']
    daily = data['daily']
    return {
        'temperature': current.get('temperature_2m'),
        'feels_like': current.get('apparent_temperature'),
        'humidity': current.get('relative_humidity_2m'),
        'pressure_mm': round(current['surface_pressure'] * 0.750062, 1),
        'wind_speed': current.get('wind_speed_10m'),
        'wind_dir': degrees_to_compass(current['wind_direction_10m']),
        'condition': WMO_CODES.get(current.get('weather_code'), 'Неизвестно'),
        'observed_at': current.get('time'), 'timezone': data.get('timezone'),
        'forecast': [
            {'date': date, 'temperature_min': daily['temperature_2m_min'][i],
             'temperature_max': daily['temperature_2m_max'][i],
             'condition': WMO_CODES.get(daily['weather_code'][i], 'Неизвестно'),
             'precipitation_mm': daily['precipitation_sum'][i]}
            for i, date in enumerate(daily['time'])
        ], 'source': 'Open-Meteo API',
    }


def get_yandex_weather(lat, lon, api_key, days):
    data = get_json('https://api.weather.yandex.ru/v2/forecast',
                    headers={'X-Yandex-Weather-Key': api_key},
                    params={'lat': lat, 'lon': lon, 'lang': 'ru_RU', 'limit': days})
    fact = data.get('fact')
    if not fact:
        raise ValueError('Яндекс Погода не вернула текущие погодные данные.')
    forecasts = []
    for item in data.get('forecasts', [])[:days]:
        day = item.get('parts', {}).get('day', {})
        forecasts.append({'date': item.get('date'),
                          'temperature_min': day.get('temp_min'),
                          'temperature_max': day.get('temp_max'),
                          'condition': YANDEX_CONDITIONS.get(day.get('condition'), day.get('condition')),
                          'precipitation_mm': day.get('prec_mm')})
    return {
        'temperature': fact.get('temp'), 'feels_like': fact.get('feels_like'),
        'humidity': fact.get('humidity'), 'pressure_mm': fact.get('pressure_mm'),
        'wind_speed': fact.get('wind_speed'), 'wind_dir': fact.get('wind_dir'),
        'condition': YANDEX_CONDITIONS.get(fact.get('condition'), fact.get('condition')),
        'observed_at': datetime.fromtimestamp(fact['obs_time'], timezone.utc).isoformat()
                       if fact.get('obs_time') else data.get('now_dt'),
        'forecast': forecasts, 'source': 'Yandex Weather API v2',
    }


def handler(event, context):
    params = event.get('queryStringParameters') or {}
    city = (params.get('city') or 'Moscow').strip()
    source = (params.get('source') or 'yandex').lower()
    if source not in ('yandex', 'openmeteo'):
        return reply(400, {'error': f'Неизвестный источник: "{source}".',
                           'available_sources': ['yandex', 'openmeteo']})
    try:
        days = int(params.get('forecast_days', params.get('limit', '3')))
    except (ValueError, TypeError):
        return reply(400, {'error': 'forecast_days и limit должны быть целыми числами.'})
    if not 1 <= days <= 3:
        return reply(400, {'error': 'Количество дней прогноза должно быть от 1 до 3.'})
    try:
        location = geocode(city)
        lat, lon = location['latitude'], location['longitude']
        if source == 'yandex':
            key = os.environ.get('YANDEX_WEATHER_API_KEY')
            if not key:
                return reply(500, {'error': 'API ключ Яндекс Погоды не настроен.'})
            weather = get_yandex_weather(lat, lon, key, days)
        else:
            weather = get_openmeteo_weather(lat, lon, days)
        weather.update({'city': location['name'], 'country': location.get('country'),
                        'coordinates': {'lat': lat, 'lon': lon},
                        'units': {'temperature': '°C', 'pressure_mm': 'mmHg',
                                  'wind_speed': 'm/s', 'humidity': '%'},
                        'timestamp': datetime.now(timezone.utc).isoformat()})
        return reply(200, weather)
    except ValueError as exc:
        return reply(400, {'error': str(exc)})
    except requests.exceptions.Timeout:
        return reply(504, {'error': 'Сервис погоды не отвечает. Попробуйте позже.'})
    except requests.exceptions.HTTPError as exc:
        status = exc.response.status_code
        message = {401: 'Неверный API-ключ Яндекс Погоды.',
                   403: 'Доступ запрещён. Проверьте тариф API Яндекс Погоды.'}.get(
                       status, f'Ошибка внешнего сервиса (HTTP {status}).')
        return reply(status, {'error': message})
    except requests.exceptions.RequestException:
        return reply(502, {'error': 'Ошибка соединения с внешним сервисом.'})
    except (KeyError, TypeError):
        return reply(502, {'error': 'Внешний сервис вернул неполные данные.'})
