# Model access

`model/model_client.py` sends structured discussion and decision requests. The direct runner supplies the round, permitted action names, receiver intervals and quality targets.

# Roles and tools

`roles/` has one file per negotiation agent (`service.py`, `ran.py`, `core.py`), each a frozen `Role` (`roles/base.py`): its goal, the tools it may call (`Role.tools`, the only source of tool permissions), the candidate kinds it may propose (`proposal_kinds`; `DOMAIN_OF` in `roles/__init__.py` is derived from them), the instruction text of each phase and its output schema builders. Roles import nothing from `orchestration/`; the protocol in `orchestration/managed_rounds/negotiation.py` depends on them.

`tools/round_tools.py` holds the immutable `RoundView` of one decision round and the registry of read tools (name, description, parameter schema, implementation) with `call_tool(view, role, name, args)`. Tools only read the snapshot; they change nothing and carry no permission table. `model/model_client.py` `structured_with_tools()` runs the function-calling loop.
