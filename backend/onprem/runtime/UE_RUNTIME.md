# On-prem UE runtime

Commissioning maps each resident to its SUPI, permitted services, initial position and gNB. Bootstrap renders one resident Pod per UE. Up to ten registrations run concurrently. Each worker reads that Pod's ue-control status for NAS registration and allowed NSSAI. The status API projects the saved result and the watched Pod UID.

## Scenario execution

A demand selects the serving cell from its position and the city access policy. The worker takes the UE lock, reuses its resident or reattaches it to the selected gNB, and uses an existing compatible PDU or activates one over NAS. For multiple UPFs the SMF selects the next session target and reports the active session's actual UPF. Each demand has a named application Pod, Service and traffic job. It reaches `traffic-active` when the receiver reports its first interval.

## Measurements and cleanup

With a latency model enabled, the worker configures the UE, serving gNB and UPF interfaces under their resource locks. The topology API reports the modeled path. The traffic manager records observed iperf receiver windows and application echo measurements separately.

Ending a scenario stops its traffic, removes its application resources and clears its traffic-control rules. The registered resident stays available for another scenario. A replacement Pod has its own UID and registration result.
