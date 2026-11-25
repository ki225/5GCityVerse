"""Native daily observation and optional AI summary routes."""

from starlette.routing import Route


def routes(observations):
    return [
        Route('/api/onprem/daily-observation', observations.daily_native_observation, methods=['GET']),
        Route('/api/onprem/daily-trend', observations.daily_trend, methods=['POST']),
    ]
