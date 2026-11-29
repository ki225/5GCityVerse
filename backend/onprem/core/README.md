# Core

Shared contracts used by the on-prem backend.

| File | Responsibility |
| --- | --- |
| `config_files.py` | Decode memory quantities from compiled configuration. Read the service catalog and commissioned city configuration. |
| `contracts.py` | Shared execution, wait condition and resource contracts. |
| `errors.py` | Application and execution errors. |
| `journal_sources.py` | Capacity journal source identifiers. |
| `json_codec.py` | Shared JSON encoding, hashing and comparison. |
| `native_dispatch.py` | Native command envelopes and dispatch evidence. |
| `settings.py` | Environment settings and project paths. |
| `struct_digest.py` | Compute the canonical SHA-256 digest of a structured city value. |
| `time_codec.py` | UTC conversion and freshness checks. |
