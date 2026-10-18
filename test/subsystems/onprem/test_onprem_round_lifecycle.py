"""Offline opt-in/configuration and process-fence drain tests; no native calls."""
import asyncio
import json
from pathlib import Path
import sqlite3
import socket
from threading import Event
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from backend.onprem.evidence.collector import NativeCollector
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.runtime.errors import RoundRuntimeBlocked
from backend.onprem.storage.rounds import RoundLedger
from backend.onprem.runtime.ue import GenerationStore, UEController
from test.subsystems.onprem.native_round_fixtures import rendered_n6_pods


def startup_socket_probe(monkeypatch, actual_bytes):
    """Exercise the real verifier without creating a host or asyncio socket."""
    import backend.onprem.traffic.tuning as tuning
    calls = []
    class Probe:
        def __enter__(self):
            calls.append("opened")
            return self
        def __exit__(self, *args): calls.append("closed")
        def setsockopt(self, level, option, value):
            assert level == socket.SOL_SOCKET and option in {socket.SO_SNDBUF, socket.SO_RCVBUF}
            assert value == 1048576
            calls.append((option, value))
        def getsockopt(self, level, option):
            assert level == socket.SOL_SOCKET
            return actual_bytes
    # Replace this module's socket binding, not socket.socket globally: asyncio
    # still needs its own real event-loop self-pipe on Windows and Linux.
    monkeypatch.setattr(tuning, "socket", SimpleNamespace(
        socket=lambda family, kind: Probe(), AF_INET=socket.AF_INET, SOCK_DGRAM=socket.SOCK_DGRAM,
        SOL_SOCKET=socket.SOL_SOCKET, SO_SNDBUF=socket.SO_SNDBUF, SO_RCVBUF=socket.SO_RCVBUF,
        IPPROTO_UDP=socket.IPPROTO_UDP))
    return calls


@pytest.mark.parametrize("cancel", [False, True])
def test_controller_stop_or_cancellation_drains_inflight_native_thread(tmp_path, monkeypatch, cancel):
    async def run():
        controller = UEController(GenerationStore(tmp_path / "ue.db"), poll_seconds=60)
        entered, finish = Event(), Event()
        controller.acquire()
        other = UEController(controller.store)
        async def reconcile():
            def native():
                entered.set()
                assert finish.wait(5)
            await asyncio.to_thread(native)
            return {}
        async def broadcast(_message):
            pass
        monkeypatch.setattr(controller, "reconcile", reconcile)
        stop = asyncio.Event()
        task = asyncio.create_task(controller.run(broadcast, stop=stop))
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            if cancel:
                task.cancel()
            else:
                stop.set()
            await asyncio.sleep(0)
            assert not task.done()
            with pytest.raises(RuntimeError, match="already owns"):
                other.acquire()
            finish.set()
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                await task
        finally:
            finish.set()
            await asyncio.gather(task, return_exceptions=True)
            controller.release()
        other.acquire()
        other.release()
    asyncio.run(run())
