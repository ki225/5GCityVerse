def page_arguments(after=0, limit=100):
    """Reject malformed/unbounded cursors before any evidence read."""
    def integer(value):
        if type(value) is int:
            return value
        if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 19:
            return int(value)
        raise ValueError("after and limit must be unsigned decimal integers")
    after, limit = integer(after), integer(limit)
    if not 0 <= after < 2**63 or not 1 <= limit <= 200:
        raise ValueError("after must be nonnegative; limit must be between 1 and 200")
    return after, limit
