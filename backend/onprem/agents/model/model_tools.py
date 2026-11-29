"""Private Responses API transport for bounded tool calls."""
from copy import deepcopy
import json
import math
import re
import time
import urllib.request
from backend.onprem.core.errors import SafeModelFailure


def _strict_json(value):
    """Reject duplicate keys and non-finite wire numbers before validation."""
    def object_pairs(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError('Duplicate JSON object key')
            result[key] = item
        return result
    def constant(_value):
        raise ValueError('Non-finite JSON number')
    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError('Non-finite JSON number')
        return number
    return json.loads(value, object_pairs_hook=object_pairs, parse_constant=constant,
                      parse_float=finite_float)


def safe_transport_failure(error):
    current=error;seen=set();status=None;reason='transport'
    for _ in range(6):
        if current is None or id(current) in seen:break
        seen.add(id(current))
        if isinstance(current,TimeoutError) or isinstance(getattr(current,'reason',None),TimeoutError) or type(current).__name__ in {'APITimeoutError','ReadTimeout','ConnectTimeout','WriteTimeout','PoolTimeout'}:
            reason='timeout'
        code=getattr(current,'code',None)
        if type(code) is int and 400<=code<=599:status=code
        # The existing client replaces HTTPError with this exact local template.
        if type(current).__name__=='OpenAIError':
            match=re.fullmatch(r'OpenAI API returned HTTP ([0-9]{3})',str(current))
            if match:status=int(match.group(1))
        current=current.__cause__ or current.__context__
    return SafeModelFailure(reason,'transport',http_status=status)


class ResponsesToolModel:
    """Use the existing private OpenAI transport; prompts contain role views only."""

    def __init__(self, client, *, model=None, schema_failure_sink=None):
        self.client = client
        if schema_failure_sink is not None and not callable(schema_failure_sink):
            raise ValueError('Invalid private schema failure sink')
        self.schema_failure_sink=schema_failure_sink
        self.model = model or client.model
        if not isinstance(self.model, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", self.model):
            raise ValueError("Invalid role model configuration")

    def _payload(self, role, phase, messages, tools, instruction, max_output_tokens):
        payload = {"model": self.model, "store": False, "input": messages,
                   "instructions": instruction, "tools": tools, "tool_choice": "required",
                   # Parallel calls exist only for up to two reads. A terminal-only
                   # turn must yield exactly one submit, never a duplicate report.
                   "parallel_tool_calls": (role in {'capacity_deployment', 'qos_policy', 'session_continuity'}
                       and phase in {'discussion_initial', 'discussion_challenge', 'discussion_response'}
                       and any(t.get('name') != 'submit_domain_assessment' for t in tools)),
                   "max_output_tokens": (self.client.max_output_tokens if max_output_tokens is None else max_output_tokens)}
        if type(payload['max_output_tokens']) is not int or payload['max_output_tokens'] < 1:
            raise ValueError('Invalid model output budget')
        if hasattr(self.client, 'reasoning_effort'):
            effort=self.client.reasoning_effort
            managed_reviewer=phase in {'discussion_initial','discussion_challenge','discussion_response'} and any(
                t.get('name')=='submit_domain_assessment'
                and 'enum' in t['parameters'].get('properties',{}).get('stopReason',{}) for t in tools)
            if managed_reviewer and effort in {'medium','high','xhigh'}:
                effort='low'
            payload['reasoning'] = {'effort': effort}
        return payload

    def count_input_tokens(self, *, role, phase, messages, tools, instruction, max_output_tokens=None,
                           deadline_at=None, timeout_seconds=None, **unused):
        """Count the same provider input before reserving a generation that otherwise cannot fit."""
        payload = self._payload(role, phase, messages, tools, instruction, max_output_tokens)
        del payload['store'], payload['max_output_tokens']
        request = urllib.request.Request(self.client.API_URL + '/input_tokens', data=json.dumps(payload).encode(),
            headers={'Authorization':'Bearer ' + self.client._api_key, 'Content-Type':'application/json'}, method='POST')
        raw = self.client._send_with_retry(request, deadline_at=deadline_at, timeout=timeout_seconds, max_retries=0)
        if len(raw) > 4096:
            return None
        body = _strict_json(raw)
        count = body.get('input_tokens') if type(body) is dict and body.get('object') == 'response.input_tokens' else None
        return count if type(count) is int and count > 0 else None

    def complete(self, *, role, phase, messages, tools, instruction, schema_diagnostic_context=None,
                 deadline_at=None, timeout_seconds=None, max_output_tokens=None, max_retries=None):
        from backend.onprem.domain.intents.proposal_schema import strict_schema, validate, SchemaMismatch
        from backend.onprem.domain.intents.contracts import compact_json_digest as schema_hash
        try:
            for tool in tools:
                if tool.get('strict') is not True:raise ValueError
                strict_schema(tool['parameters'])
        except (ValueError,KeyError,TypeError):raise SafeModelFailure('schema','tool') from None
        payload = self._payload(role, phase, messages, tools, instruction, max_output_tokens)
        if deadline_at is not None and (type(deadline_at) not in (int, float)
                or not math.isfinite(deadline_at) or time.time() >= deadline_at):
            raise SafeModelFailure('timeout', 'transport')
        if timeout_seconds is not None and (type(timeout_seconds) not in (int, float)
                or not math.isfinite(timeout_seconds) or timeout_seconds <= 0):
            raise ValueError('Invalid model request timeout')
        request = urllib.request.Request(self.client.API_URL, data=json.dumps(payload).encode(),
            headers={"Authorization": "Bearer " + self.client._api_key, "Content-Type": "application/json"}, method="POST")
        # Snapshot the actual serialized request, never reconstruct it later
        # from mutable tool dictionaries or retain prompt/header contents.
        sent_schemas=({t['name']:deepcopy(t['parameters']) for t in json.loads(request.data)['tools']}
            if self.schema_failure_sink is not None else {})
        def planning_context():
            source=schema_diagnostic_context if type(schema_diagnostic_context) is dict else {}
            window=source.get('planning_window',{})
            def number(v):return v if type(v) in (int,float) and math.isfinite(v) else None
            return dict(planning_window={k:number(window.get(k)) for k in ('requested_at','proposal_deadline')}
                if type(window) is dict else {},send_checked_at=number(source.get('send_checked_at')))
        sent_context=planning_context()
        response_id=None
        normalized_usage=reported_model=None
        def response_failure(reason,stage,**details):
            error=SafeModelFailure(reason,stage,response_id=response_id,**details)
            error.provider_usage=normalized_usage
            error.reported_model=reported_model
            return error
        try:
            # Older offline clients have the one-argument transport. The actual
            # production client accepts the remaining round/request budget.
            import inspect
            transport = self.client._send_with_retry
            parameters = inspect.signature(transport).parameters
            bounded = {}
            if 'deadline_at' in parameters:
                bounded['deadline_at'] = deadline_at
            if 'timeout' in parameters:
                bounded['timeout'] = timeout_seconds
            if 'max_retries' in parameters:
                bounded['max_retries'] = max_retries
            raw = transport(request, **bounded)
            if deadline_at is not None and time.time() >= deadline_at:
                raise SafeModelFailure('timeout', 'transport')
        except Exception as error:
            raise safe_transport_failure(error) from None
        try:
            if len(raw) > 2 * 1024 * 1024:
                raise SafeModelFailure('validation','response')
            body = _strict_json(raw)
            response_id=body.get('id')
            usage=body.get('usage')
            if (type(usage) is dict and all(type(usage.get(k)) is int and usage[k]>=0
                    for k in ('input_tokens','output_tokens','total_tokens'))
                    and usage['total_tokens']==usage['input_tokens']+usage['output_tokens']):
                normalized_usage={k:usage[k] for k in ('input_tokens','output_tokens','total_tokens')}
            reported_model=body.get('model')
            if not isinstance(reported_model,str) or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',reported_model):
                reported_model=None
            if isinstance(body,dict) and body.get('status')=='incomplete':
                failure=response_failure('incomplete','response')
                incomplete=(body.get('incomplete_details') or {}).get('reason')
                if incomplete in ('max_output_tokens','content_filter'):
                    failure.safe_evidence['incomplete_reason']=incomplete
                raise failure
            if any(part.get('type')=='refusal' for item in body.get('output',[]) if isinstance(item,dict)
                    for part in item.get('content',[]) if isinstance(part,dict)):
                raise response_failure('refusal','response')
            if (body.get("status") != "completed" or not isinstance(body.get("id"), str)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", body["id"])):
                raise response_failure('validation','response')
        except SafeModelFailure:
            raise
        except Exception:
            raise SafeModelFailure('schema','response') from None
        try:
            calls = [{"id": item["call_id"], "name": item["name"], "arguments": _strict_json(item["arguments"])}
                     for item in body["output"] if item.get("type") == "function_call"]
            if not calls:raise ValueError
            call_ids = [call['id'] for call in calls]
            if any(not isinstance(value, str) or not value.strip() or len(value) > 256
                   for value in call_ids):
                raise ValueError
            if len(set(call_ids)) != len(call_ids):
                raise ValueError
            schemas={t['name']:t['parameters'] for t in tools}
            for call in calls:
                if call['name'] not in schemas:raise ValueError
                validate(call['arguments'],schemas[call['name']])
            return {"response_id": body["id"], "calls": calls, "continuation": body["output"],
                'reported_model': reported_model,
                'usage': normalized_usage,
                'argument_bytes': sum(len(item['arguments'].encode('utf-8')) for item in body['output']
                                      if item.get('type') == 'function_call'),
                'tool_schema_sha256':{name:schema_hash(s) for name,s in schemas.items()}}
        except SchemaMismatch as error:
            if self.schema_failure_sink is not None:
                try:
                    actual=next(item['arguments'] for item in body['output']
                        if item.get('type')=='function_call' and item.get('call_id')==call['id'])
                    self.schema_failure_sink(dict(schema='cityverse.private-model-schema-failure/v1',
                        role=role,phase=phase,response_id=response_id,tool=call['name'],
                        sent_schema=deepcopy(sent_schemas[call['name']]),
                        validation_schema=deepcopy(schemas[call['name']]),
                        actual_arguments_json=actual,actual_arguments=deepcopy(call['arguments']),
                        sent_planning_context=sent_context,
                        validation_planning_context=planning_context(),
                        failure_path=error.path,failure_reason=error.reason,observed_at=time.time()))
                except Exception:
                    import logging
                    logging.getLogger(__name__).warning('model.private_schema_capture_failed')
            raise response_failure('schema','tool',field_path=error.path,
                schema_failure_reason=error.reason) from None
        except Exception:
            raise response_failure('tool','tool') from None


