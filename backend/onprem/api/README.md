# HTTP and WebSocket API

`app.py` defines the public paths and methods. The server starts with `python -m backend.onprem.api.system.server`.

| Routes | Data and operations |
| --- | --- |
| `/api/system/*` | Liveness, cached health, runtime stream. |
| `/api/network/*` | Core status, per-slice counts, topology history and daily trends. Missing measurements appear as unknown. |
| `/api/city/*` | Infrastructure, map paths, population, bootstrap status and start. |
| `/api/scenarios/*` | Demand revisions, queue, round progress, receiver samples, events and cleanup. |
| `/api/ai/*`, `/api/intents/*` | Decision retry, structured intents, operations and configured action catalog. |

The PCF callback listener runs separately in the cluster.
