"""Service capability facts advertised to the city workspace."""

SCHEMA = "cityverse.service-requirements/v2"


class ServiceRequirementCompiler:
    @staticmethod
    def capabilities():
        return {"schemaVersion": SCHEMA, "protocols": ["udp"],
                "rtt": {"statistic": "p95", "sameTrafficWindowAvailable": True,
                        "reason": "Native probe overlaps each directional receiver window"}}
