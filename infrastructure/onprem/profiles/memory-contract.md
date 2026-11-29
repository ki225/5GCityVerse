# Exact compiled memory contract

Portable capacity and identity profiles retain integer `memoryBytes`.
The existing `cityverse.helm-adapter/v1` host profile retains integer `memoryMiB`;
the compiler multiplies it by 1048576 exactly, without changing any approved
profile capacity. Compiled `city.hostEnvelope` (including every reserve) and
`city.sites.*.admissionBudget` now emit `memoryBytes` as canonical decimal strings.
Recompile existing city inputs to migrate; do not rename an MiB amount to bytes.

The string format is `0` or a nonzero digit followed by digits. Signs, whitespace,
leading zeroes, booleans, floating point and exponents are rejected. Python parses
to arbitrary precision integers; no signed 64-bit or IEEE-754 truncation occurs.
This representation preserves values above 2^53 through Helm's JSON conversion.
The compiler does not round site caps or per-UE requests to MiB. Empty sites still
reserve no host capacity. CPU/resource policies and admission remain unchanged.

Worker supply and site-grant APIs still express their own amounts in integral MiB.
Comparisons against the byte-valued city cap multiply the complete grant sum by
1048576; no division or flooring of caps is used. Bootstrap/domain resource and
deployment-claim accounting use integer bytes independently of those APIs.
