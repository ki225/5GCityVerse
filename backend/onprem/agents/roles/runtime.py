"""Enforce domain tool isolation against immutable round input, not live state."""
from copy import deepcopy

from backend.onprem.errors import ContractError


class DomainRoleRuntime:
    def __init__(self, *, context, binding, input_digest):
        self.context = deepcopy(context)
        self.binding = deepcopy(binding)
        self.input_digest = input_digest

    def run_role(self, definition, state):
        if state.get('role') != definition.key or definition.allow_delegation is not False:
            raise ContractError('discussion_invalid_role_runtime')
        registry = {tool.name: tool for tool in definition.tools}
        calls = state.get('calls')
        if type(calls) is not list or not 1 <= len(calls) <= 2:
            raise ContractError('discussion_invalid_tool_batch')
        ids = set()
        # Validate the entire requested batch before reading. A role can never
        # select another domain's tools, delegation, or any execution function.
        for call in calls:
            if (type(call) is not dict or set(call) != {'id', 'name', 'arguments'}
                    or type(call['id']) is not str or not call['id'] or call['id'] in ids
                    or call['name'] not in registry):
                raise ContractError('discussion_tool_not_allowed')
            ids.add(call['id'])
        return [dict(callId=call['id'], tool=call['name'], result=registry[call['name']].invoke(
            call['arguments'], context=self.context, binding=self.binding, input_digest=self.input_digest))
            for call in calls]
