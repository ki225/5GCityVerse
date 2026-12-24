"""OpenAI Responses API text adapter for the on-prem backend."""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.request

from backend.onprem.core import agent_gateway, agent_telemetry
from backend.onprem.runtime.clients.http_transport import NoRedirect

ALLOWED_MODEL = "gpt-5.5"

_TRANSPORT_CLASSES=frozenset({'authentication','rate_limited','server_error','http_error',
    'connect_timeout','read_timeout','timeout','dns','tls','connection','cancelled','unknown'})
_TRANSPORT_STAGES=frozenset({'responses_open','responses_read','responses_send'})
_EXCEPTION_TYPES=frozenset({'HTTPError','URLError','TimeoutError','gaierror','SSLError',
    'SSLCertVerificationError','ConnectionError','ConnectionRefusedError','ConnectionResetError',
    'BrokenPipeError','OSError','CancelledError','OpenAIError','Exception'})


def _safe_transport_diagnostic(error,stage,*,attempt=None):
    """No exception text, URL, HTTP body, request or general headers are inspected."""
    def name(value):
        label=type(value).__name__
        return label if label in _EXCEPTION_TYPES else 'UnexpectedError'
    value=dict(schema='cityverse.model-transport-failure/v1',classification='unknown',
        stage=stage if stage in _TRANSPORT_STAGES else 'responses_send',
        exception_type=name(error),cause_type=None,http_status=None,retry_after_seconds=None)
    if type(attempt) is int and 1<=attempt<=4:value['attempt_number']=attempt
    cause=error.reason if isinstance(error,urllib.error.URLError) else error
    if cause is not error:value['cause_type']=name(cause)
    if isinstance(error,urllib.error.HTTPError):
        status=error.code
        if type(status) is int and 100<=status<=599:
            value['http_status']=status
            value['classification']=('authentication' if status in {401,403} else
                'rate_limited' if status==429 else 'server_error' if status>=500 else 'http_error')
        try:
            retry=error.headers.get('Retry-After') if error.headers is not None else None
            if type(retry) is str and re.fullmatch(r'[0-9]{1,4}(?:\.[0-9]{1,3})?',retry):
                seconds=float(retry)
                if 0<=seconds<=3600:value['retry_after_seconds']=seconds
        except Exception:pass # Optional diagnostics cannot replace a transport failure.
    elif isinstance(cause,asyncio.CancelledError):value['classification']='cancelled'
    elif isinstance(cause,socket.gaierror):value['classification']='dns'
    elif isinstance(cause,ssl.SSLError):value['classification']='tls'
    elif isinstance(cause,TimeoutError):
        value['classification']={'responses_open':'connect_timeout','responses_read':'read_timeout'}.get(stage,'timeout')
    elif isinstance(cause,OSError):value['classification']='connection'
    return value


def _record_transport_failure(error,stage,*,attempt=None):
    """Copy only a locally validated finite diagnostic, never arbitrary metadata."""
    try:existing=getattr(error,'transport_diagnostic',None)
    except Exception:existing=None
    if type(existing) is dict:
        expected={'schema','classification','stage','exception_type','cause_type','http_status','retry_after_seconds'}
        if (set(existing) in (expected,expected|{'attempt_number'})
                and existing.get('schema')=='cityverse.model-transport-failure/v1'
                and type(existing.get('classification')) is str and existing['classification'] in _TRANSPORT_CLASSES
                and type(existing.get('stage')) is str and existing['stage'] in _TRANSPORT_STAGES
                and type(existing.get('exception_type')) is str and existing['exception_type'] in _EXCEPTION_TYPES|{'UnexpectedError'}
                and (existing.get('cause_type') is None or type(existing['cause_type']) is str
                    and existing['cause_type'] in _EXCEPTION_TYPES|{'UnexpectedError'})
                and (existing.get('http_status') is None or type(existing['http_status']) is int and 100<=existing['http_status']<=599)
                and (existing.get('retry_after_seconds') is None or type(existing['retry_after_seconds']) in (int,float)
                    and 0<=existing['retry_after_seconds']<=3600 and math.isfinite(existing['retry_after_seconds']))
                and ('attempt_number' not in existing or type(existing['attempt_number']) is int and 1<=existing['attempt_number']<=4)):
            return dict(existing)
    value=_safe_transport_diagnostic(error,stage,attempt=attempt)
    try:logging.getLogger(__name__).warning('model.transport_failure %s',json.dumps(value,sort_keys=True,allow_nan=False))
    except Exception:pass
    return value


class OpenAIError(RuntimeError):
    """A configuration, transport, or generation failure without secret details."""


class StructuredOutputError(OpenAIError):
    """Bounded per-response evidence, without model text, identities or prompts."""
    def __init__(self,category,*,response_id=None,schema_sha256=None,field_path=None):
        codes={'refusal':'model_refused','incomplete':'model_response_incomplete',
            'schema':'model_response_schema_invalid','transport':'model_transport_unavailable'}
        if category not in codes:raise ValueError('Unknown structured model failure')
        self.category=category;self.code=codes[category]
        super().__init__(self.code)
        self.safe_evidence={'code':self.code,'category':category,'stage':'response'}
        if isinstance(response_id,str) and re.fullmatch(r'[A-Za-z0-9_-]{1,128}',response_id):
            self.safe_evidence['response_id']=response_id
        if isinstance(schema_sha256,str) and re.fullmatch('[0-9a-f]{64}',schema_sha256):
            self.safe_evidence['schema_sha256']=schema_sha256
        if isinstance(field_path,str) and re.fullmatch(r'root(?:\.(?:field|item)\[[0-9]+\])*',field_path):
            self.safe_evidence['field_path']=field_path[:256]


class OpenAIClient:
    API_URL = "https://api.openai.com/v1/responses"
    ALLOWED_MODEL = ALLOWED_MODEL

    def __init__(self, api_key: str, model: str, timeout: float = 45,
                 max_output_tokens: int = 2048, max_retries: int = 1,
                 retry_backoff_seconds: float = 1, reasoning_effort: str = "medium"):
        if not api_key.strip() or any(c in api_key for c in "\r\n"):
            raise OpenAIError("OPENAI_API_KEY is required and must be a single line")
        if model != self.ALLOWED_MODEL:
            raise OpenAIError("Only OPENAI_MODEL=gpt-5.5 is allowed")
        if not math.isfinite(timeout) or timeout <= 0:
            raise OpenAIError("OPENAI_TIMEOUT_SECONDS must be finite and greater than zero")
        if not isinstance(max_output_tokens, int) or max_output_tokens <= 0:
            raise OpenAIError("OPENAI_MAX_OUTPUT_TOKENS must be a positive integer")
        if not isinstance(max_retries, int) or max_retries < 0 or max_retries > 3:
            raise OpenAIError("OPENAI_MAX_RETRIES must be an integer from zero through three")
        if not math.isfinite(retry_backoff_seconds) or retry_backoff_seconds < 0 or retry_backoff_seconds > 10:
            raise OpenAIError("OPENAI_RETRY_BACKOFF_SECONDS must be finite from zero through ten")
        if reasoning_effort not in {"none", "low", "medium", "high", "xhigh"}:
            raise OpenAIError("Unsupported GPT-5.5 reasoning effort")
        self._api_key = api_key.strip()
        self.model = model
        self.timeout = timeout
        self.max_output_tokens = max_output_tokens
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.reasoning_effort = reasoning_effort
        self._transport = None  # an httpx transport for tests; None means the network

    @classmethod
    def from_env(cls):
        if os.environ.get("AI_PROVIDER", "openai") != "openai":
            raise OpenAIError("This adapter requires AI_PROVIDER=openai")
        try:
            timeout = float(os.environ.get("OPENAI_TIMEOUT_SECONDS", "45"))
            tokens = int(os.environ.get("OPENAI_MAX_OUTPUT_TOKENS", "4096"))
            retries = int(os.environ.get("OPENAI_MAX_RETRIES", "1"))
            backoff = float(os.environ.get("OPENAI_RETRY_BACKOFF_SECONDS", "1"))
        except ValueError:
            raise OpenAIError("Invalid OpenAI timeout or output-token configuration") from None
        return cls(
            os.environ.get("OPENAI_API_KEY", ""),
            os.environ.get("OPENAI_MODEL", cls.ALLOWED_MODEL),
            timeout,
            tokens,
            retries,
            backoff,
        )

    def generate_text(self, prompt: str, system_instruction: str = "") -> str:
        return self.generate_text_with_metadata(prompt, system_instruction)[0]

    def generate_structured_with_metadata(self,prompt,system_instruction,*,name,schema):
        """Actual Responses strict JSON-schema request; never falls back to text."""
        request, digest = self._structured_request(prompt, system_instruction, name, schema)
        with agent_gateway.call('model', 'openai.responses', model=self.model):
            try:raw=self._send_with_retry(request)
            except asyncio.CancelledError as error:
                _record_transport_failure(error,'responses_send')
                raise
            except Exception as error:
                failure=StructuredOutputError('transport',schema_sha256=digest)
                failure.transport_diagnostic=_record_transport_failure(error,'responses_send')
                raise failure from None
            return self._structured_result(raw, schema, digest)

    async def structured(self, prompt, instructions, *, name, schema):
        """One cancellable Responses request. The scheduler owns the next attempt."""
        import httpx
        request, digest = self._structured_request(prompt, instructions, name, schema)
        with agent_gateway.call('model', 'openai.responses', model=self.model):
            with agent_gateway.attempt('http', 'openai.responses') as attempt:
                async with (httpx.AsyncClient(timeout=self.timeout) as client,
                            client.stream('POST', self.API_URL, headers={**dict(request.header_items()), **attempt.headers},
                                          content=request.data) as response):
                    if not response.is_success:
                        try:
                            failure = json.loads(await response.aread()).get('error', {})
                            detail = str(failure.get('code') or failure.get('type') or '')[:90]
                            if response.status_code == 400:
                                detail += ' ' + str(failure.get('message') or '')[:220]
                        except (TypeError, ValueError, AttributeError):
                            detail = ''
                        failure = OpenAIError(f'Responses API HTTP {response.status_code} {detail}'.rstrip())
                        failure.http_status = response.status_code
                        attempt.settle('failed', f'http_{response.status_code}')
                        raise failure
                    raw = bytearray()
                    async for chunk in response.aiter_bytes():
                        raw.extend(chunk)
                        if len(raw) > 2 * 1024 * 1024:
                            raise OpenAIError('Responses API exceeded size limit')
            return self._structured_result(raw, schema, digest)

    async def structured_with_tools(self, prompt, instructions, *, name, schema, tools, call_tool,
                                    max_tool_rounds=4, max_tool_calls=8, before_request=None):
        """The tool loop below (_structured_with_tools: (answer, meta)); a failure carries what the call had used by then:
        `usage` (None while no response had arrived, e.g. a transport error) and `requests`."""
        state = {}
        try:
            return await self._structured_with_tools(prompt, instructions, name=name, schema=schema, tools=tools,
                                                     call_tool=call_tool, max_tool_rounds=max_tool_rounds,
                                                     max_tool_calls=max_tool_calls, state=state, before_request=before_request)
        except (asyncio.CancelledError, Exception) as failure:
            failure.requests = state.get('requests', 0)
            failure.usage = state.get('usage')
            failure.usage_incomplete = state.get('reported', 0) < failure.requests
            raise

    async def _structured_with_tools(self, prompt, instructions, *, name, schema, tools, call_tool,
                                     max_tool_rounds, max_tool_calls, state, before_request):
        """Responses API function calling, then a strict json_schema final answer: (answer, meta).

        tools: [{"type":"function","name":..,"description":..,"parameters":{..},"strict":True}]. call_tool(name, args) -> dict
        runs synchronously and cheaply (a pure read). meta is the usual structured() metadata plus toolCalls=[{name,
        arguments, ms, resultBytes, error, callId}], usage={input_tokens, output_tokens} summed over the requests, and requests=n.
        After max_tool_rounds tool rounds or max_tool_calls calls the next request carries tool_choice "none". With
        store=false every request carries the whole history: the prompt, all earlier output items (reasoning included)
        and the function_call_output items."""
        import httpx
        from backend.onprem.domain.intents.proposal_schema import strict_schema
        from backend.onprem.domain.intents.contracts import compact_json_digest as schema_hash
        strict_schema(schema);digest=schema_hash(schema)
        if not isinstance(prompt,str) or not prompt.strip() or not re.fullmatch('[A-Za-z0-9_-]{1,64}',name):
            raise OpenAIError('Invalid structured request')
        calls,usage,history,requests,rounds=[],dict(input_tokens=0,output_tokens=0),[],0,0
        parent=agent_gateway.current()
        retry=next(parent.reruns) if parent else 0  # the caller retries by running this whole loop again
        headers={'Authorization':'Bearer '+self._api_key,'Content-Type':'application/json'}
        async with httpx.AsyncClient(timeout=self.timeout,transport=self._transport) as client:
            while True:
                forced=rounds>=max_tool_rounds or len(calls)>=max_tool_calls
                payload={'model':self.model,'store':False,'input':[dict(role='user',content=prompt)]+history if history else prompt,
                    'instructions':instructions,'max_output_tokens':self.max_output_tokens,
                    'reasoning':{'effort':self.reasoning_effort},'include':['reasoning.encrypted_content'],
                    'text':{'format':{'type':'json_schema','name':name,'strict':True,'schema':schema}}}
                if tools:
                    payload.update(tools=tools,tool_choice='none' if forced else 'auto',parallel_tool_calls=True)
                with agent_gateway.call('model','openai.responses',model=self.model,turn=requests+1,retry=retry) as gate:
                    if before_request is not None:
                        try:
                            if before_request(usage) is False and tools:
                                forced=True
                                payload['tool_choice']='none'
                        except Exception as refusal:
                            gate.settle('denied',getattr(refusal,'code',None) or type(refusal).__name__)
                            raise
                    content=json.dumps(payload,allow_nan=False).encode()
                    requests+=1
                    state['requests']=requests
                    with agent_gateway.attempt('http','openai.responses',retry=retry) as attempt:
                        response=await client.post(self.API_URL,headers={**headers,**attempt.headers},content=content)
                        if not response.is_success:attempt.settle('failed',f'http_{response.status_code}')
                    if not response.is_success:
                        try:
                            failure=response.json().get('error',{})
                            detail=str(failure.get('code') or failure.get('type') or '')[:90]
                            if response.status_code==400:detail+=' '+str(failure.get('message') or '')[:220]
                        except (TypeError,ValueError,AttributeError):detail=''
                        failure=OpenAIError(f'Responses API HTTP {response.status_code} {detail}'.rstrip())
                        failure.http_status=response.status_code
                        failure.code=f'provider_http_{response.status_code}'
                        raise failure
                    raw=response.content
                    if len(raw)>2*1024*1024:raise OpenAIError('Responses API exceeded size limit')
                    try:
                        body=json.loads(raw)
                        reported=body.get('usage') if isinstance(body.get('usage'),dict) else {}
                        agent_telemetry.model_usage(gate,reported,body.get('model'))
                        if all(type(reported.get(key)) is int and reported[key] >= 0 for key in usage):
                            for key in usage:
                                usage[key]+=reported[key]
                            state['usage']=usage
                            state['reported']=state.get('reported',0)+1
                    except (ValueError,AttributeError):
                        raise StructuredOutputError('schema',schema_sha256=digest) from None
                    items=self._response_items(body,digest)
                    pending=[i for i in items if i.get('type')=='function_call']
                    if not pending:
                        answer,meta=self._structured_result(raw,schema,digest)
                        return answer,dict(meta,toolCalls=calls,usage=state.get('usage'),requests=requests,
                                           usage_incomplete=state.get('reported',0)<requests)
                    if forced:  # the model ignored tool_choice none: no final answer to validate
                        for item in pending:
                            with agent_gateway.call('tool',item.get('name')) as gate:gate.settle('denied','call_limit')
                        raise StructuredOutputError('schema',response_id=body.get('id') if isinstance(body.get('id'),str) else None,
                            schema_sha256=digest)
                rounds+=1
                history+=items
                for item in pending:
                    tool,error,result,arguments,ms=item.get('name'),None,None,{},0
                    with agent_gateway.call('tool',tool) as gate:  # received first: the refusals below never reach call_tool
                        try:
                            arguments=json.loads(item.get('arguments') or '{}')
                            if not isinstance(arguments,dict):raise ValueError
                        except ValueError:
                            arguments,result,error={},dict(error='arguments are not a JSON object'),'invalid_arguments'
                        if result is None and len(calls)>=max_tool_calls:
                            result,error=dict(error='tool call limit reached; give the final answer'),'call_limit'
                        if result is not None:gate.settle('denied',error)
                        else:
                            started=time.monotonic()
                            try:result=call_tool(tool,arguments)
                            except Exception as failure:
                                result=dict(error=f'tool failed: {type(failure).__name__}')
                                gate.settle('failed',type(failure).__name__)
                            ms=round((time.monotonic()-started)*1000,1)
                            error=result.get('error') if isinstance(result,dict) else None
                            if error:gate.settle('failed','tool_error')
                    text=json.dumps(result,ensure_ascii=False,default=str)
                    calls.append(dict(name=tool,arguments=arguments,ms=ms,resultBytes=len(text.encode()),error=error,callId=gate.id))
                    history.append(dict(type='function_call_output',call_id=item.get('call_id'),output=text))

    def _structured_request(self, prompt, system_instruction, name, schema):
        from backend.onprem.domain.intents.proposal_schema import strict_schema
        from backend.onprem.domain.intents.contracts import compact_json_digest as schema_hash
        strict_schema(schema);digest=schema_hash(schema)
        if not isinstance(prompt,str) or not prompt.strip() or not re.fullmatch('[A-Za-z0-9_-]{1,64}',name):
            raise OpenAIError('Invalid structured request')
        payload={'model':self.model,'store':False,'input':prompt,'instructions':system_instruction,
            'max_output_tokens':self.max_output_tokens,'reasoning':{'effort':self.reasoning_effort},
            'text':{'format':{'type':'json_schema','name':name,'strict':True,'schema':schema}}}
        request=urllib.request.Request(self.API_URL,data=json.dumps(payload,allow_nan=False).encode(),
            headers={'Authorization':'Bearer '+self._api_key,'Content-Type':'application/json'},method='POST')
        return request, digest

    @staticmethod
    def _response_items(body, digest):
        """Apply the same completion and refusal checks before reading tools or a final answer."""
        response_id=body.get('id')
        items=body.get('output')
        def failure(category):
            return StructuredOutputError(category,response_id=response_id,schema_sha256=digest)
        if body.get('status')=='incomplete':
            raise failure('incomplete')
        if not isinstance(items,list) or any(not isinstance(i,dict) or not isinstance(i.get('content') or [],list) for i in items):
            raise failure('schema')
        if any(part.get('type')=='refusal' for item in items for part in item.get('content') or [] if isinstance(part,dict)):
            raise failure('refusal')
        if body.get('status')!='completed' or not isinstance(response_id,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',response_id):
            raise failure('schema')
        if any(i.get('type')=='function_call' and i.get('status','completed')!='completed' for i in items):
            raise failure('incomplete')
        return items

    @staticmethod
    def _structured_result(raw, schema, digest):
        from backend.onprem.domain.intents.proposal_schema import validate, SchemaMismatch
        response_id=None
        try:
            if len(raw)>2*1024*1024:raise ValueError
            body=json.loads(raw)
            agent_telemetry.model_usage(agent_gateway.current(),body.get('usage'),body.get('model'))
            response_id=body.get('id')
            items=OpenAIClient._response_items(body,digest)
            texts=[part['text'] for item in items if item.get('type')=='message'
                for part in item.get('content',[]) if part.get('type')=='output_text' and isinstance(part.get('text'),str)]
            if len(texts)!=1:raise ValueError
            value=json.loads(texts[0],parse_constant=lambda _:(_ for _ in ()).throw(ValueError()))
            validate(value,schema)
        except StructuredOutputError:raise
        except SchemaMismatch as error:
            raise StructuredOutputError('schema',response_id=response_id,schema_sha256=digest,field_path=error.path) from None
        except Exception:
            raise StructuredOutputError('schema',response_id=response_id,schema_sha256=digest) from None
        meta={'response_id':response_id,'reported_model':body.get('model'),'output_format':'json_schema','strict':True,'schema_sha256':digest}
        usage=body.get('usage')
        keys=('input_tokens','output_tokens')
        if isinstance(usage,dict) and all(type(usage.get(k)) is int and usage[k]>=0 for k in keys):
            meta['usage']={k:usage[k] for k in keys}
        return value,meta

    def generate_text_with_metadata(self, prompt: str, system_instruction: str = "") -> tuple[str, dict]:
        """Return this response's bounded identity without mutable shared state."""
        if not isinstance(prompt, str) or not prompt.strip():
            raise OpenAIError("A non-empty text prompt is required")
        payload = {"model": self.model, "input": prompt, "max_output_tokens": self.max_output_tokens,
                   "reasoning": {"effort": self.reasoning_effort}}
        if system_instruction:
            payload["instructions"] = system_instruction
        request = urllib.request.Request(
            self.API_URL,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Authorization": f"Bearer {self._api_key}", "Content-Type": "application/json"},
            method="POST",
        )
        with agent_gateway.call('model', 'openai.responses', model=self.model):
            return self._text_result(self._send_with_retry(request))

    @staticmethod
    def _text_result(raw):
        if len(raw) > 2 * 1024 * 1024:
            raise OpenAIError("OpenAI response exceeded the supported size")
        try:
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError
            agent_telemetry.model_usage(agent_gateway.current(), body.get("usage"), body.get("model"))
            if body.get("status") not in {None, "completed"}:
                raise OpenAIError("OpenAI did not return a complete answer")
            response_id = body.get("id")
            metadata = {}
            if isinstance(response_id, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', response_id):
                metadata = {'response_id': response_id}
            text = "".join(
                part["text"]
                for item in body.get("output", [])
                if isinstance(item, dict) and item.get("type") == "message"
                for part in item.get("content", [])
                if isinstance(part, dict) and part.get("type") == "output_text"
                and isinstance(part.get("text"), str)
            )
        except (ValueError, TypeError, KeyError, AttributeError):
            raise OpenAIError("OpenAI returned an invalid response") from None
        if not text.strip():
            raise OpenAIError("OpenAI returned no answer text")
        return text, metadata

    def _send_with_retry(self, request: urllib.request.Request, *, deadline_at=None, timeout=None, max_retries=None) -> bytes:
        # A cancelled asyncio waiter cannot interrupt urllib in its worker
        # thread. Bound the request and retries themselves, then reject late
        # responses at the caller rather than claiming cancellation succeeded.
        if deadline_at is not None and (type(deadline_at) not in (int, float) or not math.isfinite(deadline_at)):
            raise OpenAIError('Invalid model request deadline')
        request_timeout = self.timeout if timeout is None else min(self.timeout, timeout)
        if type(request_timeout) not in (int, float) or not math.isfinite(request_timeout) or request_timeout <= 0:
            raise OpenAIError('Invalid model request timeout')
        retry_limit = self.max_retries if max_retries is None else max_retries
        if type(retry_limit) is not int or not 0 <= retry_limit <= self.max_retries:
            raise OpenAIError('Invalid model retry budget')
        # urlopen would follow a redirect with a second request that no attempt counts.
        opener = urllib.request.build_opener(NoRedirect())
        for attempt in range(retry_limit + 1):
            remaining = float('inf') if deadline_at is None else deadline_at-time.time()
            if remaining <= 0:
                raise TimeoutError('Model request deadline exceeded')
            stage='responses_open'
            try:
                with agent_gateway.attempt('http', 'openai.responses', retry=attempt) as gate:
                    for name, value in gate.headers.items():
                        request.add_header(name, value)
                    with opener.open(request, timeout=min(request_timeout, remaining)) as response:
                        stage='responses_read'
                        return response.read(2 * 1024 * 1024 + 1)
            except urllib.error.HTTPError as exc:
                status=exc.code if type(exc.code) is int and 100<=exc.code<=599 else None
                retryable = status is not None and (status in {408, 409, 429} or 500 <= status <= 599)
                if not retryable or attempt >= retry_limit:
                    failure=OpenAIError(f"OpenAI API returned HTTP {status}" if status is not None else
                        'OpenAI API connection failed or timed out')
                    failure.transport_diagnostic=_record_transport_failure(exc,stage,attempt=attempt+1)
                    raise failure from None
            except (urllib.error.URLError, TimeoutError, OSError) as error:
                if attempt >= retry_limit:
                    failure=OpenAIError("OpenAI API connection failed or timed out")
                    failure.transport_diagnostic=_record_transport_failure(error,stage,attempt=attempt+1)
                    raise failure from None
            except asyncio.CancelledError as error:
                error.transport_diagnostic=_record_transport_failure(error,stage,attempt=attempt+1)
                raise
            except Exception as error:
                # Unknown failures were never retryable; keep their original type.
                diagnostic=_record_transport_failure(error,stage,attempt=attempt+1)
                try:error.transport_diagnostic=diagnostic
                except Exception:pass
                raise
            if self.retry_backoff_seconds:
                pause = self.retry_backoff_seconds * (attempt + 1)
                if deadline_at is not None and time.time()+pause >= deadline_at:
                    raise TimeoutError('Model retry exceeds request deadline')
                time.sleep(pause)
        raise OpenAIError("OpenAI API connection failed or timed out")


def main():
    parser = argparse.ArgumentParser(description="Call OpenAI using server-side environment credentials")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--prompt")
    source.add_argument("--prompt-file", type=Path)
    args = parser.parse_args()
    try:
        prompt = args.prompt if args.prompt_file is None else args.prompt_file.read_text(encoding="utf-8")
        print(OpenAIClient.from_env().generate_text(prompt))
    except (OpenAIError, OSError) as exc:
        print(f"OpenAI request failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
