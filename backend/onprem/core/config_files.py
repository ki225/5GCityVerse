"""Read and validate values from the commissioned compiler configuration."""
import json
from pathlib import Path


def service_profile_catalog():
    path = Path(__file__).resolve().parents[3] / 'shared/service-profiles.json'
    return json.loads(path.read_text(encoding='utf-8'))


def require(value, reason):
    if not value:
        raise ValueError(reason)
