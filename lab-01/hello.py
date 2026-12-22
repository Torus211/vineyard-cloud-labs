import json


def handler(event, context):
    params = event.get('queryStringParameters') or {}
    lang = params.get('lang', 'ru').lower()
    if lang not in ('ru', 'en'):
        return {'statusCode': 400,
                'headers': {'Content-Type': 'application/json; charset=utf-8'},
                'body': json.dumps({'error': 'Допустимые языки: ru, en'}, ensure_ascii=False)}
    name = params.get('name') or 'World'
    message = f'Hello, {name}!' if lang == 'en' else f'Привет, {name}!'
    return {'statusCode': 200,
            'headers': {'Content-Type': 'application/json; charset=utf-8'},
            'body': json.dumps({'message': message}, ensure_ascii=False)}
