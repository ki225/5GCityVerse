"""A PDU identifier is unique only within its UE and lifecycle generation."""
from .definitions import Value


class SessionKey(Value):
    ue_id: str
    pdu_session_id: int
    generation: str
