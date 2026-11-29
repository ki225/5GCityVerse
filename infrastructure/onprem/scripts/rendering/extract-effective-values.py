#!/usr/bin/env python3
"""Extract Helm's computed values export; never merge overlays in Python."""
import sys
import json
import yaml

documents = list(yaml.safe_load_all(sys.stdin))
if (len(documents) != 1 or documents[0].get('kind') != 'ConfigMap'
        or documents[0].get('metadata', {}).get('name') != 'cityverse-effective-values-export'):
    raise SystemExit('Exactly one Helm computed-values export required')
values = yaml.safe_load(documents[0]['data']['values.yaml'])
if (not isinstance(values, dict) or values.get('city', {}).get('coordinates', {}).get('unit') != 'm'
        or not values.get('compiledCity')
        or not values.get('city', {}).get('gnbs') or not values.get('images', {}).get('traffic')):
    raise SystemExit('Computed values missing validated metre authority, gNBs or traffic image')
# Keep YAML 1.1 boolean-looking coordinate keys quoted for any subsequent Helm use.
print(json.dumps(values, indent=2, allow_nan=False))
