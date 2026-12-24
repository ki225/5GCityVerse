"""Synthetic model responses for protocol replay. No measurement, billing or model quality is inferred."""
import json

import httpx

from backend.onprem.agents.model.model_client import OpenAIClient
from backend.onprem.agents.roles import DOMAIN_OF


def answer(name, prompt):
    gaps = prompt.get("gaps", {})
    brief = dict(protectedUeIds=gaps.get("protectedUeIds", [])[:20],
                 issues=[dict(ueId=r["ueId"], metric=r["metric"], severity="major" if r["confirmed"] else "minor")
                         for r in gaps.get("issues", [])[:20]])
    if name.endswith("_brief"):
        return brief
    if "review" in name:
        votes = []
        for p in prompt["proposals"]:
            risk = next((o for o in p["objectionOptions"] if o["reasonCode"] == "protected_ue_risk"), None)
            vote = dict(verdict="object", **risk) if risk else dict(verdict="accept", affectedUe="none", metric="none",
                                                                     reasonCode="addresses_issue")
            votes.append(dict(vote, candidateId=p["candidateId"]))
        return dict(reviews=votes)

    candidates = [c for c in prompt["candidates"] if not
                  (prompt.get("conflicts", {}).get(c["id"]) or {}).get("protectedUeIds")]
    # Prefer the least loaded eligible cell. A self-check or objection can rule out an initially attractive move.
    drafts = []
    for domain in sorted({DOMAIN_OF[c["kind"]] for c in candidates}):
        choices = (c for c in candidates if DOMAIN_OF[c["kind"]] == domain)
        best = min(choices, key=lambda c: ((c["evidence"].get("access") or {}).get("utilizationIfMoved", 1), c["id"]))
        drafts.append(dict(candidateId=best["id"]))
    result = dict(proposals=drafts, abstainReason="none" if drafts else "no_improvement")
    if name.startswith("negotiation_single_"):
        result.update(brief)
    return result


def mock_client():
    def respond(request):
        payload = json.loads(request.content)
        inputs = payload["input"]
        prompt = json.loads(inputs if isinstance(inputs, str) else inputs[0]["content"])
        name = payload["text"]["format"]["name"]
        if isinstance(inputs, str) and payload.get("tool_choice") == "auto":
            item = dict(type="function_call", id="fc_1", call_id="read_1", name="get_round_overview",
                        arguments="{}", status="completed")
        else:
            item = dict(type="message", role="assistant",
                        content=[dict(type="output_text", text=json.dumps(answer(name, prompt)))])
        return httpx.Response(200, json=dict(id="offline", model="mock", status="completed", output=[item],
                                             usage=dict(input_tokens=10, output_tokens=5)))

    client = OpenAIClient("offline", OpenAIClient.ALLOWED_MODEL)
    client._transport = httpx.MockTransport(respond)
    return client
