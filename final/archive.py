"""Prepare an S3 upload. Actual upload requires --upload and may be billable."""
import json,sys,subprocess,base64
from pathlib import Path
topic=json.loads(Path('results/data.json').read_text())['topic']
raw=Path('results/raw.jsonl').read_bytes()
bucket='vineyard-weather-archive'
key=f'lab11/{topic}/raw.jsonl'
cli=['evo','--profile','agent','s3']
args=cli+['put',bucket,key,'--content-base64',base64.b64encode(raw).decode(),'--content-type','application/x-ndjson']
if sys.argv[1:]==['--upload']:
    listing=json.loads(subprocess.check_output(cli+['ls',bucket,'--prefix',key,'--json']))
    if listing['count']:sys.exit('Object already exists')
    subprocess.run(args+['--yes'],check=True)
else:
    subprocess.run(args+['--dry-run'],check=True)
