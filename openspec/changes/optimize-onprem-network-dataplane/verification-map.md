# Requirement scenario verification map

Status as of 2026-10-06. Offline tests establish contracts. The live commands and raw artifacts named below remain pending until an operator run produces them.

| Spec scenario | Offline verification | Live evidence required |
| --- | --- | --- |
| Throughput run completes while functional acceptance fails | `test_health_cleanup_or_functional_regression_blocks_improvement` | A/B result plus unchanged functional acceptance receipt |
| Functional artifact submitted as throughput evidence | `test_functional_profile_is_rejected_at_manifest_and_run_boundaries` | None |
| Optional ethtool query unsupported | `test_each_optional_ethtool_query_may_be_explicitly_unsupported` | Raw `ethtool -l/-k/-g/-S` command, exit, stderr before/after |
| Required evidence absent or another epoch | `test_completeness_requires_receiver_drop_queue_identity_timing_and_cleanup`, `test_mixed_epoch_and_stale_evidence_fail_closed` | Telemetry capture with VM, guest, interface and session epochs |
| Render two-queue UPF NIC | `test_two_queue_upf_render_is_consistent_and_readable`, `test_render_cli_loads_candidate_and_requires_vm_name` | QEMU command and guest RX/TX queue readback from `check-net-queues` |
| Queue count exceeds vCPU | `test_invalid_queue_values_fail_before_preflight_or_mutation` | None; invalid input must fail before live mutation |
| QEMU two queues, guest one | `test_missing_partial_stale_and_mismatched_readback_fail_closed`, `test_check_readback_uses_candidate_inventory_request` | `check-net-queues` receipt for candidate inventory and each targeted NIC |
| A/B inputs differ beyond queue count | `test_any_nonqueue_input_change_invalidates_ab` | Immutable A/B manifests and raw version/MTU/offload/workload inventory |
| A/B meets improvement threshold | `test_exact_fifteen_percent_goodput_is_improvement_with_full_evidence`, `test_exact_fifteen_percent_cpu_reduction_is_improvement` | Three complete real baseline and three candidate run artifacts, receiver metrics, CPU/drops/latency and functional acceptance |
| Complete A/B below threshold | `test_below_threshold_is_explicit_no_improvement`, `test_primary_metric_regression_is_explicit` | Same 3+3 live artifacts |
| Config and offline tests pass without live A/B | `test_complete_schema_parsers_delta_and_truthful_claim_states`, `test_incomplete_mixed_or_sender_only_evidence_is_invalid` | None; present result remains configured only |

The live result must link the exact raw artifacts and keep invalid attempts. A configured queue, an offline fixture, or an external FRU-Lab measurement does not satisfy a live row.
