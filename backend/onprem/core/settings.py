"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations
from dataclasses import dataclass
from functools import cache
from dotenv import load_dotenv
from pathlib import Path
import os
import re


SLICES = {
    "embb": {"sst": 1, "sd": "000001", "pool": "10.101.0.0/21"},
    "urllc": {"sst": 2, "sd": "000002", "pool": "10.102.0.0/21"},
    "mmtc": {"sst": 3, "sd": "000004", "pool": "10.103.0.0/21"},
    "v2x": {"sst": 4, "sd": "000005", "pool": "10.104.0.0/21"},
}


BASE_IMSI = 208930100000001


ENDPOINTS = {name: f"172.22.{61 + index}.20" for index, name in enumerate(SLICES)}


PROJECT_ROOT = Path(__file__).resolve().parents[3]


LEGACY_TRAFFIC_IMAGE = 'networkstatic/iperf3@sha256:c1e4a239a83d1d60975bce1c9b7661af5517e362bf335f66a2c5b6adaeb4f19f'

IMAGE_ENV = 'CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE'

def traffic_image(environment=None):
    environment = os.environ if environment is None else environment
    value = environment.get(IMAGE_ENV, LEGACY_TRAFFIC_IMAGE)
    if not isinstance(value, str) or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', value):
        raise ValueError('Traffic image must be digest pinned')
    return value


@cache
def native_traffic_image():
    """One image for the native lifetime; ordinary settings reads do not resolve it."""
    return traffic_image()


@dataclass(frozen=True)
class ApiSettings:
    state_file: Path
    ue_state_file: Path
    round_state_file: Path
    cors_origins: tuple[str, ...]
    canonical_reports: bool = False

    @classmethod
    def from_environment(cls):
        load_dotenv(PROJECT_ROOT / '.env', override=False)
        report_mode = os.environ.get('CITYVERSE_ONPREM_CANONICAL_REPORTS', 'false')
        if report_mode not in ('false', 'true'):
            raise ValueError('CITYVERSE_ONPREM_CANONICAL_REPORTS must be true or false')
        return cls(
            Path(os.environ.get('CITYVERSE_LOCAL_STATE_FILE', PROJECT_ROOT / '.tmp/cityverse-onprem-state.json')),
            Path(os.environ.get('CITYVERSE_ONPREM_UE_STATE_FILE', PROJECT_ROOT / '.tmp/onprem-ue.sqlite3')),
            Path(os.environ.get('CITYVERSE_ONPREM_ROUND_STATE_FILE', PROJECT_ROOT / '.tmp/onprem-rounds.sqlite3')),
            tuple(x.strip() for x in os.environ.get('CITYVERSE_CORS_ORIGINS',
                'http://localhost:5173,http://127.0.0.1:5173').split(',') if x.strip()),
            canonical_reports=report_mode == 'true',
        )
