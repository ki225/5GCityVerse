import json

import pytest

from backend.onprem.integrations.openai.openai_client import OpenAIError
from backend.onprem.policy.ai_policy import OpenAIPolicyPlanner
from backend.onprem.tests.test_onprem_ai_policy import client_for, facts


def test_planner_rejects_completed_tool_call_without_response_identity():
    snapshot, candidates, decision = facts()
    client = client_for(decision, [])
    original = client._send_with_retry

    def without_response_id(request):
        body = json.loads(original(request))
        body.pop("id", None)
        return json.dumps(body)

    client._send_with_retry = without_response_id

    with pytest.raises(OpenAIError, match="no complete, valid policy tool call"):
        OpenAIPolicyPlanner(client, clock=lambda: 101).plan(snapshot, candidates)
