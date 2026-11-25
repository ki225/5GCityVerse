"""Bounded schema-checked stage tools and parallel read dispatch."""
from dataclasses import dataclass
import math
from backend.onprem.errors import AgentLoopBlocked

def object_schema(properties=None):
    properties = properties or {}
    return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}


def check_arguments(value, schema):
    """Small closed JSON schema subset used by the public tool interfaces."""
    if "anyOf" in schema:
        for option in schema["anyOf"]:
            try:
                check_arguments(value, option)
                return
            except AgentLoopBlocked:
                pass
        raise AgentLoopBlocked("tool.invalid_arguments")
    kind = schema.get("type")
    valid = {"object": type(value) is dict, "string": type(value) is str,
             "integer": type(value) is int, "number": type(value) in (int, float),
             "null": value is None, "boolean": type(value) is bool}.get(kind, False)
    if not valid or ("enum" in schema and value not in schema["enum"]):
        raise AgentLoopBlocked("tool.invalid_arguments")
    if kind == "object":
        if set(value) != set(schema["properties"]):
            raise AgentLoopBlocked("tool.invalid_arguments")
        for key, item in value.items():
            check_arguments(item, schema["properties"][key])
    if kind in {"integer", "number"} and (not math.isfinite(value)
            or value < schema.get("minimum", -math.inf) or value > schema.get("maximum", math.inf)):
        raise AgentLoopBlocked("tool.invalid_arguments")
    if kind == "string" and (len(value) > schema.get("maxLength", 256)
                             or len(value) < schema.get("minLength", 0)):
        raise AgentLoopBlocked("tool.invalid_arguments")


@dataclass(frozen=True)
class StageTool:
    name: str
    description: str
    schema: dict
    handler: object
    terminal: bool = False
    writes: bool = False
    parallel_safe: bool = False

    def definition(self):
        return {"type": "function", "name": self.name, "description": self.description,
                "parameters": self.schema, "strict": True}



"""Bounded LangGraph fan-out/fan-in for an already validated read batch."""
from operator import add
from typing import Annotated, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from langsmith import tracing_context


class _BatchState(TypedDict):
    results: Annotated[list, add]


class ParallelReadTools:
    """Drain every read, then return results in the model's original call order.

    The caller validates tool scope before dispatch. This ephemeral graph has
    no checkpoint or write tools and cannot authorize native changes.
    """

    def __init__(self, maximum_concurrency=4):
        if type(maximum_concurrency) is not int or not 1 <= maximum_concurrency <= 8:
            raise ValueError('Invalid parallel read concurrency')
        self.maximum_concurrency = maximum_concurrency

    def run(self, calls, execute):
        def read(state):
            index = state['index']
            try:
                result, error = execute(calls[index]), None
            except Exception as exc:
                # Returning the failure lets sibling reads finish before the
                # role fails. No model continuation or terminal can race them.
                result, error = None, exc
            return {'results': [(index, result, error)]}

        builder = StateGraph(_BatchState)
        builder.add_node('read', read)
        builder.add_conditional_edges(START,
            lambda _: [Send('read', {'index': index}) for index in range(len(calls))], ['read'])
        builder.add_edge('read', END)
        graph = builder.compile(checkpointer=False, name='cityverse_precheck_read_batch')
        with tracing_context(enabled=False):
            completed = graph.invoke({'results': []}, {'max_concurrency': self.maximum_concurrency})
        ordered = sorted(completed['results'], key=lambda row: row[0])
        for _, _, error in ordered:
            if error is not None:
                raise error
        return [result for _, result, _ in ordered]
