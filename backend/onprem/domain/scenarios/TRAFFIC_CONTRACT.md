# Traffic semantics and generator limits

The existing city-traffic/v2 and service-requirements/v2 request schemas retain
their Mbps inputs. Existing resolved-service-requirements/v2 fields retain kbps.
`trafficSemantics` is an additive `cityverse.traffic-semantics/v1` view whose
rate fields all use decimal **bps**. Conversion is explicit: kbps × 1000.

## API transport

The service profile endpoint describes configured generator limits. A frozen demand selects a traffic profile and can specify quality targets. Each receiver interval records its actual rate, packet counts and loss. The application probe supplies round-trip timing. The decision runner uses these observations to evaluate a change. [Service compiler](service_requirements.py) · [Receiver measurements](../../runtime/traffic/scenario_job.py)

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

`generatorLimits` has schema `cityverse.generator-limits/v1`, unit `bps`,
`systemPerDirectionBps`, `systemCombinedBps`, `perUePerDirectionBps`,
`perScenarioPerDirectionBps`, `senderPerUePerDirectionBps`, `minUes`, `maxUes`,
`sources` identifying default/environment per setting, and
`capacityVerified:false`. It has no capacity expiry because it is configuration.
