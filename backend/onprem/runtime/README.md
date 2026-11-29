# Native runtime

`resources/kube_cache.py` maintains one list/watch inventory per Kubernetes kind. Bootstrap waits on the relevant workload and checks its native endpoint.

`scenarios/city_scenario_startup.py` launches one pipeline per demand. `scenarios/demand_resources.py` selects the gNB and UPF and establishes the PDU. `traffic/scenario_job.py` manages iperf and application echo samples. `ue/scenario_latency.py` reconciles shared interface rules under resource locks.

`scenarios/decision_actions.py` publishes the available action catalog, including flow start/stop, placing/removing applications, reestablishing sessions, reattachment, deploying gNBs, scaling NFs and changing session QoS. The runner offers the actions supported by the deployment.
