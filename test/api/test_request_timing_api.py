"""HTTP timing proves a response without persisting credentials or query values."""
import json

from starlette.testclient import TestClient
from backend.onprem.api.app import create_app


def test_timing_records_requests_and_exposes_correlation_headers(api, tmp_path, monkeypatch):
    output = tmp_path/'http.jsonl'
    monkeypatch.setenv('CITYVERSE_HTTP_TIMING_FILE', str(output))
    client = TestClient(create_app(context=api.context))
    try:
        response = client.get('/api/onprem/scenario-rounds/current?private=secret-query', headers={
            'X-CityVerse-Request-Id': 'e2e-known-request', 'Authorization': 'secret-header'})
        assert response.status_code == 200
        assert response.headers['x-cityverse-request-id'] == 'e2e-known-request'
        assert response.headers['server-timing'].startswith('app;dur=')
        missing = client.get('/not-a-route')
        assert missing.status_code == 404
        rows = [json.loads(line) for line in output.read_text().splitlines()]
        assert len(rows) == 2
        first = rows[0]
        assert first['requestId'] == 'e2e-known-request' and first['responseCompleted']
        assert first['totalMs'] >= first['applicationMs'] >= 0
        assert rows[1]['status'] == 404 and rows[1]['outcome'] == 'http_error'
        assert 'secret-query' not in output.read_text() and 'secret-header' not in output.read_text()
        preflight=client.options('/api/onprem/scenario-rounds',headers={
            'Origin':api.context.settings.cors_origins[0],'Access-Control-Request-Method':'POST',
            'Access-Control-Request-Headers':'X-CityVerse-Request-Id'})
        assert preflight.status_code==200 and 'server-timing' in preflight.headers
        last=json.loads(output.read_text().splitlines()[-1])
        assert last['method']=='OPTIONS' and last['status']==200
    finally:
        client.close()
