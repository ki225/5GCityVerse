# Direct execution

`composition/bootstrap.py` creates the shared cache, resource locks, repositories and workers. The ASGI lifespan opens them and waits for shutdown.

`city_bootstrap/bootstrap_runtime.py` schedules infrastructure by dependency wave and registers resident UEs concurrently. `scenario_runs/service.py` dispatches frozen demands from SQLite. `managed_rounds/direct_decision.py` runs automatic discussion, action selection, execution and measurement, plus manual retry.
