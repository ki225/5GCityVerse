"""City catalog adapter with explicit package imports and no sys.path mutation."""
from backend.cloud.app.config import EVENT_CONFIG

EVENT_DURATION_SECONDS = 180
TERMINAL_STATUSES = {
    'AGENT_COMPLETE', 'AGENT_DEGRADED', 'AGENT_BLOCKED', 'AGENT_FAILED',
    'AGENT_CANCELLED', 'SIMULATION_COMPLETE', 'SIMULATION_DEGRADED', 'SIMULATION_BLOCKED',
}
