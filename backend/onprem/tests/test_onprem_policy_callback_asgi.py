import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

import pytest

from backend.onprem.policy.policy_callback import CallbackStore
from backend.onprem.api.policy_callback_asgi import create_app


BASE = "http://pcf:8080/npcf-policyauthorization/v1"


def invoke(app, path, body=b"{}", peer="127.0.0.1", headers=None, method="POST"):
    async def run():
        output=[]
        async def receive():return {"type":"http.request","body":body}
        async def send(value):output.append(value)
        await app({"type":"http","path":path,"method":method,"client":(peer,1234),"headers":headers or []},receive,send)
        return output[0]["status"],output[1]["body"]
    return asyncio.run(run())


def test_asgi_keeps_actual_peer_and_token_fences(tmp_path):
    store=CallbackStore(tmp_path/'callback.sqlite',"s"*40,["127.0.0.1"],BASE)
    token=store.register("a1","a"*64)
    app=create_app(store,"m"*40)
    body=json.dumps({"termCause":"PDU_SESSION_TERMINATION","resUri":BASE+"/app-sessions/owned"}).encode()
    path="/notifications/a1/"+token
    assert invoke(app,path,body,peer="127.0.0.2",headers=[(b'x-forwarded-for',b'127.0.0.1')])[0]==403
    assert invoke(app,path,body)[0]==204
    assert invoke(app,path,body)[0]==204
    assert len(store.read('a1')['receipts'])==1
    assert invoke(app,path,b'x'*65537)[0]==413
    assert invoke(app,'/admin/actions/a1',method='GET')[0]==403
    assert invoke(app,'/admin/actions/a1',headers=[(b'authorization',b'Bearer '+b'm'*40)],method='GET')[0]==200


def test_real_http2_prior_knowledge_and_http1_health(tmp_path):
    pytest.importorskip("hypercorn",reason="Run callback transport suite in pinned callback environment")
    h2_connection=pytest.importorskip("h2.connection")
    h2_events=pytest.importorskip("h2.events")
    store=CallbackStore(tmp_path/'callback.sqlite',"s"*40,["127.0.0.1"],BASE)
    token=store.register("wire","b"*64)
    with socket.socket() as allocated:
        allocated.bind(('127.0.0.1',0))
        port=allocated.getsockname()[1]
    env={**os.environ,'CITYVERSE_AF_CALLBACK_SECRET':'s'*40,'CITYVERSE_AF_ADMIN_TOKEN':'m'*40,
         'CITYVERSE_AF_PCF_IPS':'127.0.0.1','CITYVERSE_AF_PCF_RESOURCE_BASE':BASE}
    process=subprocess.Popen([sys.executable,'-m','backend.onprem.api.policy_callback_asgi','--host','127.0.0.1','--port',str(port),'--state',str(tmp_path/'callback.sqlite')],
                             cwd=Path(__file__).resolve().parents[3],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    try:
        deadline=time.monotonic()+10
        while True:
            try:
                with urlopen(f'http://127.0.0.1:{port}/health',timeout=.5) as response:
                    assert json.load(response)['transport']=='http1-h2c'
                break
            except OSError:
                if time.monotonic()>deadline:raise
                time.sleep(.05)
        with socket.create_connection(('127.0.0.1',port),timeout=5) as connection:
            client=h2_connection.H2Connection()
            client.initiate_connection()
            connection.sendall(client.data_to_send())
            body=json.dumps({'termCause':'PDU_SESSION_TERMINATION','resUri':BASE+'/app-sessions/wire'}).encode()
            client.send_headers(1,[(':method','POST'),(':scheme','http'),(':authority',f'127.0.0.1:{port}'),(':path','/notifications/wire/'+token),('content-type','application/json'),('content-length',str(len(body)))])
            client.send_data(1,body,end_stream=True)
            connection.sendall(client.data_to_send())
            status=None
            ended=False
            while not ended:
                payload=connection.recv(65536)
                assert payload
                for event in client.receive_data(payload):
                    if isinstance(event,h2_events.ResponseReceived):status=dict(event.headers)[b':status']
                    if isinstance(event,h2_events.StreamEnded):ended=True
                pending=client.data_to_send()
                if pending:connection.sendall(pending)
            assert status==b'204'
        restored=CallbackStore(tmp_path/'callback.sqlite',"s"*40,["127.0.0.1"],BASE)
        assert restored.read('wire')['uri']==BASE+'/app-sessions/wire'
        assert len(restored.read('wire')['receipts'])==1
    finally:
        process.terminate()
        process.wait(timeout=10)
