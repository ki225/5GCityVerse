# On-prem backend

The ASGI application shares KubeCache, resource locks and SQLite repositories across bootstrap, scenarios, AI decisions and API readers. Bootstrap runs dependency waves and parallel registration. Each scenario demand advances independently through steps and records its receiver measurements. The decision loop chooses from the deployed action catalog.

- [agents](agents/README.md) — Model access.
- [api](api/README.md) — HTTP and WebSocket API.
- [core](core/README.md) — Core.
- [domain](domain/README.md) — Domain.
- [intents](intents/README.md) — City demands and intents.
- [orchestration](orchestration/README.md) — Direct execution.
- [runtime](runtime/README.md) — Runtime.
- [storage](storage/README.md) — SQLite storage.
- [operations](operations/README.md) — commissioning, provisioning and cleanup.
- [images](images/README.md) and [traffic_manager](traffic_manager/README.md) — build inputs.

## System state machine

`GET /api/system/state` reports both `city.state` and `scenario.state`. The backend derives the scenario state from city readiness, the persisted round and its latest AI decision, pending submissions and live AI tasks. The same snapshot drives the UI and the write guards. See [state derivation](orchestration/system_state/state.py) and [snapshot service](orchestration/system_state/service.py).

### City bootstrap

```mermaid
stateDiagram-v2
    [*] --> CITY_BLOCKED : Bootstrap prerequisites are missing
    [*] --> CITY_ABSENT : Prerequisites are present and bootstrap is idle
    CITY_BLOCKED --> CITY_ABSENT : Prerequisites become available
    CITY_ABSENT --> CITY_STARTING : Request infrastructure bootstrap
    CITY_STARTING --> CITY_PARTIAL : Bootstrap is idle with incomplete infrastructure or registration
    CITY_PARTIAL --> CITY_STARTING : Resume bootstrap or request UE registration
    CITY_STARTING --> CITY_READY : All infrastructure targets are ready and all roster UEs are registered
    CITY_STARTING --> CITY_FAILED : Bootstrap operation or target fails
    CITY_FAILED --> CITY_STARTING : Retry bootstrap
    CITY_READY --> CITY_PARTIAL : A readiness check becomes incomplete without a reported failure
    CITY_READY --> CITY_FAILED : A readiness check reports a failure
```

The reference setup starts infrastructure bootstrap, waits for WebConsole before provisioning subscribers, then waits for both infrastructure and subscriber provisioning before requesting registration of the 20-UE roster. Bootstrap establishes city readiness. Scenario startup handles PDU sessions and application traffic. See [bootstrap runtime](orchestration/city_bootstrap/bootstrap_runtime.py) and [setup script](../../scripts/setup.sh).

### Scenario lifecycle

`NO_CITY` takes precedence whenever the city leaves `CITY_READY`. When readiness returns, the API derives the scenario state again from the stored round and queue. The diagram shows a cold start with no stored round and the subsequent operator flows.

```mermaid
stateDiagram-v2
    state "EDITING (no live round)" as EditIdle
    state "EDITING (live round)" as EditLive

    [*] --> NO_CITY
    NO_CITY --> EditIdle : CITY_READY with no live or queued round
    EditIdle --> SUBMITTING : Validate and freeze the draft, then queue it
    EditLive --> SUBMITTING : Submit a replacement round
    SUBMITTING --> EditIdle : Cancel the queued first round
    SUBMITTING --> EditLive : Replacement does not start and the previous round is still running
    SUBMITTING --> STARTING : Begin startup for the queued round
    SUBMITTING --> STOPPING : Clean up the previous round before replacement
    STOPPING --> SUBMITTING : Cleanup verified and a replacement is queued
    STARTING --> AI : At least one demand reaches traffic-active
    STARTING --> FAILED_RECOVERABLE : No demand reaches traffic-active
    FAILED_RECOVERABLE --> STARTING : Reconcile startup and retry failed demands
    FAILED_RECOVERABLE --> STOPPING : End the failed round

    state "Running round with AI lock" as AI {
        [*] --> OBSERVING
        OBSERVING --> AI_DECIDING : Begin a decision
        AI_DECIDING --> AI_APPLYING : Checked action enters execution
        AI_DECIDING --> OBSERVING : Decision ends without an applied action
        AI_APPLYING --> AI_MEASURING : Action applied and awaiting receiver samples
        AI_APPLYING --> OBSERVING : Execution ends without pending measurement
        AI_MEASURING --> OBSERVING : Measurement recorded
        AI_MEASURING --> AI_DECIDING : Next decision starts before measurement completes
    }

    AI --> EditLive : Edit window opens with no live AI task or pending decision work
    AI --> EditLive : State read detects and releases an orphaned AI lock
    EditLive --> AI : Request one manual AI decision
    STARTING --> STOPPING : End the round
    AI --> STOPPING : End the round while AI is active
    EditLive --> STOPPING : End the round
    STOPPING --> EditIdle : Cleanup verified and no replacement is queued
    STOPPING --> CLEANUP_BLOCKED : Cleanup blocked or verification unavailable
    CLEANUP_BLOCKED --> STOPPING : Retry cleanup
```

- `EDITING` exposes `editWindow=open`. The API reports `roundSeq=0` without a live round and `roundSeq=1` in `EDITING` with a running round. Traffic and receiver monitoring can continue while the operator prepares the next round. Submission validates and freezes the draft before queueing. The coordinator verifies cleanup of any previous round before it starts the replacement. See [submission](intents/application/city_demand_workspace.py) and [round coordinator](runtime/scenarios/coordinator.py).
- The four AI states hold `lock.held=true`. Guarded writes return `409 system.locked_by_ai`, and the operator can still stop the round. The automatic loop defaults to five decisions. It opens the edit window when the schedule ends or when no AI runner is configured. The projected state still depends on live AI tasks and the latest decision phase, including whether it is waiting for receiver samples. See [write guards](orchestration/system_state/service.py) and [decision runner](orchestration/managed_rounds/direct_decision.py).
- Startup tracks each demand independently. A running round can include failed demands alongside verified traffic. Ending a round stops AI tasks and monitoring, cleans up owned resources and verifies release. A completed round or a failed round with verified cleanup is treated as released. See [round startup and cleanup](runtime/scenarios/city_scenario_startup.py) and [state derivation](orchestration/system_state/state.py).

### Backend restart and recovery

```mermaid
stateDiagram-v2
    state "Inspect persisted round" as Inspect
    state "Resume startup" as Resume
    state "Restore running round" as Restore
    state "Retry failed-startup cleanup" as Clean
    state "Derive state from city, round and queue" as Project

    [*] --> Inspect : Controller acquires its process fence
    Inspect --> Resume : Persisted round is starting
    Inspect --> Restore : Persisted round is running
    Inspect --> Clean : Failed startup has unverified cleanup
    Inspect --> Project : Other stored state or no direct round
    Resume --> Restore : Startup reaches running
    Resume --> Clean : Startup fails
    Restore --> Project : Cancel interrupted decision phases and restart traffic monitors and AI scheduling
    Clean --> Project : Persist the cleanup result
```

Recovery uses the persisted automatic decision count. An already open edit window keeps the automatic loop closed. While serving a state read, the backend can also release an orphaned AI lock on a running round with a closed edit window, no live AI task and a stale active or awaiting-measurement decision. The timeout is 1.5 times the combined decision and action budgets, or 495 seconds with the default budgets. The read reports `ai_lock_orphaned` after cleanup. See [coordinator recovery](runtime/scenarios/coordinator.py) and [state read and watchdog](orchestration/system_state/service.py).
