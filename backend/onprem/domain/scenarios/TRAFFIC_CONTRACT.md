# Traffic semantics and generator limits

The existing city-traffic/v2 and service-requirements/v2 request schemas retain
their Mbps inputs. Existing resolved-service-requirements/v2 fields retain kbps.
`trafficSemantics` is an additive `cityverse.traffic-semantics/v1` view whose
rate fields all use decimal **bps**. Conversion is explicit: kbps × 1000.

## API transport

`GET /api/scenarios/service-profiles` returns the semantics schema and generator limits. The formal intent traffic command records the demand in its start receipt. [Service compiler](service_requirements.py) · [Traffic command](../../orchestration/scenario_runs/intent_traffic.py)

The semantics view contains `services[profile]` with `ueCount`, `slice`,
`offeredPerUe`, `offeredTotal`, `sla`, and `evaluation`. Each rate object has
`uplinkBps`, `downlinkBps`, and `combinedBps` (UL + DL). `slices[slice]`
contains `ueCount`, `offeredTotal`, and `requiredMinimum`; `system` contains
`ueCount` and `offeredTotal`. SLA throughput targets use `minUplinkBps` and
`minDownlinkBps`; scope, latency, loss and evaluation settings are preserved.
`sliceObjectives` remains independent. Missing SLA remains null. A zero
required minimum means no throughput minimum was requested, not a measured
capacity. Offered load never creates an SLA.

`policyCeiling`, `approvedCapacity`, `configuredCapacity`, `physicalCapacity`
are distinct capacity states. Without an explicit source each is
`{"status":"unknown","fact":null}`. Each fact needs an independently supplied capacity source.

Consumers with an authoritative source can supply a fact to `traffic_contract`:

```json
{"scope":"system-total","scopeId":"round-example","sourceKind":"approved",
 "sourceRef":"receipt-example","rates":{"uplinkBps":1000000,
 "downlinkBps":2000000,"combinedBps":3000000},"validFrom":100,"validUntil":160}
```

Scope is `per-ue`, `scenario-total`, `slice-total`, or `system-total`.
Source kind must match the target field (`policy`, `approved`, `configured`,
`physical`). Validity uses finite Unix seconds and `[validFrom, validUntil)`.
Status is `current`, `not_yet_valid`, or `expired`. A current descriptor alone
does not prove round/generation/ownership or authorize execution. Expired
capacity must not be promoted to current capacity. Configured facts cannot
be relabeled as physical facts.

## Operator settings

Environment values are integer **kbps**; advertised generator limits are **bps**.
Environment values take precedence over the defaults below. Invalid settings
fail closed with `TRAFFIC_GENERATOR_LIMIT_UNAVAILABLE` and `invalidSetting`.

| Environment variable | Scope | Default | Maximum |
| --- | --- | --- | --- |
| `CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS` | system, each direction | 10000 | 400000 |
| `CITYVERSE_ONPREM_QOS_MAX_COMBINED_KBPS` | system, UL + DL | twice effective direction setting | 800000 |
| `CITYVERSE_ONPREM_QOS_MAX_PER_UE_KBPS` | each UE, each direction | 4000 | 4000 |
| `CITYVERSE_ONPREM_QOS_MAX_PER_SCENARIO_KBPS` | each scenario, each direction | effective direction setting | 400000 |

All ceilings apply simultaneously. Raising the system ceiling does not raise
the sender ceiling or bypass combined, scenario, population, commissioned
capability, ownership or native evidence checks. Current sender compiler and
batch transport support at most 4000 kbps per UE per direction. Public traffic
still requires 1..100 UEs. These are generator bounds, not network capacity.
Functional mode keeps its existing workload path and admission behavior.

`generatorLimits` has schema `cityverse.generator-limits/v1`, unit `bps`,
`systemPerDirectionBps`, `systemCombinedBps`, `perUePerDirectionBps`,
`perScenarioPerDirectionBps`, `senderPerUePerDirectionBps`, `minUes`, `maxUes`,
`sources` identifying default/environment per setting, and
`capacityVerified:false`. It has no capacity expiry because it is configuration.

Generator rejections carry `scopedViolations` with the resource, scope, requested amount, limit, unit and comparison. [Traffic admission](traffic_admission.py)
