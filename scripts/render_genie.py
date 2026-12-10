"""Resolve and sort the Genie configuration."""
import argparse
import json
import os
from pathlib import Path
import re

parser = argparse.ArgumentParser()
parser.add_argument('--catalog', default=os.getenv('BUNDLE_VAR_catalog'))
parser.add_argument('--schema', default=os.getenv('BUNDLE_VAR_schema'))
args = parser.parse_args()

for value in (args.catalog, args.schema):
    if not value or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', value):
        parser.error(
            'Supply --catalog and --schema or their BUNDLE_VAR_ environment variables.'
        )

path = (
    Path(__file__).resolve().parents[1]
    / 'src/genie/zombiehunter.geniespace.json'
)

space = json.loads(path.read_text(encoding='utf-8'))

# Resolve catalog and schema
for table in space['data_sources']['tables']:
    table_name = table['identifier'].rsplit('.', 1)[-1]
    table['identifier'] = f'{args.catalog}.{args.schema}.{table_name}'

# Sort tables by identifier
space['data_sources']['tables'].sort(
    key=lambda table: table['identifier']
)

path.write_text(
    json.dumps(space, indent=2) + '\n',
    encoding='utf-8'
)

print("Genie configuration generated successfully.")

for table in space['data_sources']['tables']:
    print(table['identifier'])