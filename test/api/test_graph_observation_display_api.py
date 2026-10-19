"""Historical Agent views reuse projections while reading fresh artifact bytes."""
from copy import deepcopy
import json

import pytest

from backend.onprem.scenarios import observability as views
from test.api.test_round_observability_api import seed_round,graph,endpoint


@pytest.mark.parametrize('fault',[None,'changed','foreign','deleted','malformed'])
def test_graph_observation_projection_keeps_fresh_refs_via_api(api,allocation,tmp_path,monkeypatch,fault):
    snapshot=seed_round(api,allocation)
    artifacts=graph(api,snapshot,tmp_path)
    source=deepcopy(snapshot);source['display_fixture_blob']='x'*200000
    ref=artifacts.put('observation',source)
    plan=artifacts.put('plan',{'action':'hold','reason':'Existing receiver evidence'})
    artifacts.audit(kind='decision',phase='plan',cycle=0,plan_ref=plan,before_ref=ref)
    loads=json.loads;parsed=[]
    def count_loads(raw,*args,**kwargs):
        if isinstance(raw,str) and 'display_fixture_blob' in raw:parsed.append(True)
        return loads(raw,*args,**kwargs)
    monkeypatch.setattr(views.json,'loads',count_loads)
    url=endpoint(snapshot,'observability')
    first=api.client.get(url)
    assert first.status_code==200
    assert first.json()['decisions'][0]['beforeSampleIds']==['window-2:concert']
    assert api.client.get(url).json()==first.json()
    assert parsed==[True]  # Repeated UI polls do not reparse the large archive.
    if fault:
        with artifacts.db() as db:
            if fault=='deleted':db.execute('DELETE FROM graph_artifacts WHERE thread_id=? AND ref=?',(artifacts.thread_id,ref))
            else:
                changed=deepcopy(source)
                if fault=='changed':changed['actions']=changed['actions'][:1]
                if fault=='foreign':changed['generation']+=1
                encoded='{' if fault=='malformed' else json.dumps(changed)
                db.execute('UPDATE graph_artifacts SET value=? WHERE thread_id=? AND ref=?',
                           (encoded,artifacts.thread_id,ref))
        if fault=='malformed':
            from starlette.testclient import TestClient
            client=TestClient(api.app,raise_server_exceptions=False)
            try:assert client.get(url).status_code==500
            finally:client.close()
        else:
            response=api.client.get(url)
            if fault in {'deleted','foreign'}:assert response.json()['decisions']==[]
            else:assert response.json()['decisions'][0]['beforeSampleIds']==['window-0:concert']
    else:
        # Agent/independent evidence reads retain the complete original object.
        assert artifacts.get(ref)==source
        assert parsed==[True,True]
