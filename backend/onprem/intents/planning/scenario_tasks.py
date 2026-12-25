STEPS = (
    ('placement', 'native', 'DemandResources.placement', ()),
    ('reattach', 'native', 'DemandResources.reattach', ('placement',)),
    ('pdu-selection', 'native', 'DemandResources.select_upf', ('placement', 'reattach')),
    ('session-active', 'native', 'DemandResources.session', ('pdu-selection',)),
    ('application-pod', 'native', 'DemandResources.create', ('session-active',)),
    ('application-service', 'native', 'DemandResources.create', ('session-active',)),
    ('application-ready', 'verification', 'DemandResources.ready', ('application-pod', 'application-service')),
    ('latency-applied', 'native', 'ScenarioLatency.reconcile', ('application-ready',)),
    ('probe-verified', 'verification', 'DemandResources.probe', ('application-ready', 'latency-applied')),
    ('traffic-started', 'native', 'ScenarioJob.start', ('probe-verified',)),
    ('traffic-active', 'verification', 'ScenarioJob.first_interval', ('traffic-started',)),
)
SATISFIED = ('completed', 'skipped')


def plan(completed=(), previous=None):
    previous = previous or {}
    return {name: dict(kind=kind, operation=operation, dependsOn=list(depends),
                       outcome='completed' if name in completed else
                       'skipped' if previous.get(name, {}).get('outcome') == 'skipped' else 'pending')
            for name, kind, operation, depends in STEPS}


def mark(tasks, name, outcome):
    return {**tasks, name: {**tasks[name], 'outcome': outcome}}


def start(tasks, name):
    if any(tasks[d]['outcome'] not in SATISFIED for d in tasks[name]['dependsOn']):
        raise RuntimeError(f'Unmet dependency for {name}')
    return mark(tasks, name, 'running')


def stop(tasks, step, *, canceled=False):
    if canceled:
        return {name: {**task, 'outcome': 'canceled'} if task['outcome'] in ('pending', 'running') else task
                for name, task in tasks.items()}
    result, tainted = {}, {step}
    for name, task in tasks.items():
        outcome = task['outcome']
        if name == step:
            outcome = 'failed'
        elif tainted.intersection(task['dependsOn']):
            tainted.add(name)
            if outcome != 'skipped':
                outcome = 'blocked'
        elif outcome not in SATISFIED:
            outcome = 'blocked'
        result[name] = {**task, 'outcome': outcome}
    return result
