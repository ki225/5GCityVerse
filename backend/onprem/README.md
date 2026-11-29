# On-prem backend

The ASGI application shares KubeCache, resource locks and SQLite repositories across bootstrap, scenarios, AI decisions and API readers. Bootstrap runs dependency waves and parallel registration. Each scenario demand advances independently through native steps and records its receiver measurements. The decision loop chooses from the deployed action catalog.

- [agents](agents/README.md) — Model access.
- [api](api/README.md) — HTTP and WebSocket API.
- [core](core/README.md) — Core.
- [domain](domain/README.md) — Domain.
- [intents](intents/README.md) — City demands and intents.
- [orchestration](orchestration/README.md) — Direct execution.
- [runtime](runtime/README.md) — Native runtime.
- [storage](storage/README.md) — SQLite storage.
- [operations](operations/README.md) — commissioning, provisioning and cleanup.
- [images](images/README.md) and [traffic_manager](traffic_manager/README.md) — native build inputs.
