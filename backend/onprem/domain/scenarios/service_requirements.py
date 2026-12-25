"""Service capability facts advertised to the city workspace."""

SCHEMA = "cityverse.service-requirements/v2"


class ServiceRequirementCompiler:
    @staticmethod
    def capabilities():
        return {"schemaVersion": SCHEMA, "protocols": ["udp"],
                "rtt": {"statistic": "mean", "sameTrafficWindowAvailable": True,
                        "reason": "Native probe overlaps the uplink receiver window"}}
