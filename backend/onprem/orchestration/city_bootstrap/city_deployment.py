"""Connect the rendered deployment plan to bootstrap waves."""
from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan


def configured_city_deployment(context):
    from backend.onprem.runtime.ue.gnb_deployment import planned_cells
    root, creates, documents = deployment_plan(context.city_deployment_configuration)
    context.direct_gnb_cells = planned_cells(context.bootstrap_commission.compiled)
    context.direct_gnb_templates = {(d['kind'], d['metadata']['name']): d for d in documents}
    context.city_bootstrap.configure(creates, root['infrastructureResourceTimeoutMilliseconds'] / 1000,
                                     root.get('bootstrapPhase', 'full'))
