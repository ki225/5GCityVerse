"""Display traffic participation separately from registration and ping probes."""
from copy import deepcopy
import math


def with_traffic_counts(snapshot):
    result = deepcopy(snapshot)
    owners = result.get("perUe", [])
    counts = result.get("counts", {})
    measurements = result.get("measurements", [])
    indexed = {row.get("supi"): row for row in owners}
    transmitting = None
    if (owners and len(indexed) == len(owners) == len(measurements)
            and {row.get("supi") for row in measurements} == set(indexed)
            and all(row.get("source") == "receiver" and row.get("roundId") == result.get("roundId")
                    and row.get("generation") == result.get("generation")
                    and row.get("sessionId") == indexed[row["supi"]].get("sessionId")
                    and all(type(row.get(key)) in (int, float) and math.isfinite(row[key]) and row[key] >= 0
                            for key in ("receivedUplinkMbps", "receivedDownlinkMbps")) for row in measurements)):
        transmitting = sum(any(row[key] > 0 for key in ("receivedUplinkMbps", "receivedDownlinkMbps"))
                           for row in measurements)
    result["trafficCounts"] = {
        "scope": "selected-round-ues", "requested": result["allocation"]["total"],
        "selected": len(owners), "registered": counts.get("registered"),
        "pduEstablished": counts.get("pduEstablished"), "connectivityVerified": counts.get("trafficVerified"),
        "observedTransmitting": transmitting,
        "measurementScope": "last-receiver-window" if transmitting is not None else "unavailable",
        "observedAt": result.get("observedAt") if transmitting is not None else None,
    }
    return result
