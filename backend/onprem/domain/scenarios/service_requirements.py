"""Service capability facts advertised to the city workspace."""

SCHEMA = "cityverse.service-requirements/v2"


class ServiceRequirementCompiler:
    @staticmethod
    def capabilities():
        return {"schemaVersion": SCHEMA, "protocols": ["udp"],
                "rtt": {"statistic": "mean", "sameTrafficWindowAvailable": False,
                        "reason": "Current native probe is adjacent to the traffic window"}}
