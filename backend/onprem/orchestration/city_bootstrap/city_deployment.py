"""Connect the rendered deployment plan to bootstrap waves."""
from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan


def configured_city_deployment(context):
    root, creates, _ = deployment_plan(context.city_deployment_configuration)
    context.city_bootstrap.configure(creates, root['infrastructureResourceTimeoutMilliseconds'] / 1000,
                                     root.get('bootstrapPhase', 'full'))
