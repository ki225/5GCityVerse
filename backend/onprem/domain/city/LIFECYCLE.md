# Pinned scenario lifecycle read

`CityModelService(..., lifecycle_reader=ScenarioLifecycleReader(existing_authority))`
exposes `read_scenario_lifecycle(validated_city, snapshot_revision, scenario_run_id)`.
The adapter reads the existing `ScenarioControlReceipts` implementation; it neither
owns another lifecycle DB nor records an event. No AI, deployment, reconciliation,
retry, stop, handoff or cleanup is dispatched by a query.

## Snapshot mapping

`CitySnapshot.lifecycleAuthorityPins` is optional for backward compatibility. Missing
or empty mappings cannot prove an absent/completed scenario. Each immutable pin requires:

- `cityId`, `configRevision`, `configDigest`, `snapshotRevision`, `scenarioRunId`;
- `authorityRevision`, `receiptRef`, `receiptDigest`;
- `evidence` with source, UTC-offset observedAt/validUntil, completeness, exact city
  snapshot revision, `scenario:<scenarioRunId>` scope and the receiptRef in evidenceRefs.

The reader validates the city/profile configuration again and requires one exact mapping.
Wrong config, city, scope, digest or ambiguous mapping is rejected. An operator/collector
must produce this mapping when capturing a snapshot; the query never fabricates it from
the latest authority record, a hash-derived integer or an assumed revision 1.

`authorityRevision` is a **canonical decimal string** on the public wire, to satisfy the city model
§6.2 without losing integer precision through JSON clients. The adapter alone parses the
explicit authority field to an integer in `[0, 9223372036854775807]`. Booleans, floats,
signs, whitespace, exponents, leading zeroes and overflow are rejected. City/config/snapshot
revisions remain opaque strings and are never cast to authority revisions.

The same SQL read matches run ID, exact authority revision and `receiptRef` against the
existing immutable event's `command_key`. Missing archives never fall back to current or
latest state. `receiptDigest` is SHA-256 of the **stored authority receipt**, serialized by
the existing city-model canonical digest (sorted JSON keys, compact separators, no NaN).
That stored document contains the internal integer authorityRevision. The detached public
receipt converts only that field to the pin's canonical decimal string; the public digest
still identifies the stored authority document, not the transformed wire representation.

## Response and evidence

The existing city-model envelope retains schemaVersion/cityId/configRevision/snapshotRevision,
scenario scope, data and issues. Data includes the pinned receipt and evidence, authority
revision/ref/digest, `receiptIsCurrent`, and `userActionEligible`.

Missing mapping/authority/receipt returns an operation error, not an empty success. A valid
historical receipt with stale, future, partial or missing snapshot/mapping evidence remains
visible as `status: unknown`, `receiptIsCurrent: false`, `userActionEligible: null`, plus issues.
The raw receipt's historical gate is preserved and explicitly not a current admission.
Malformed identity/digest or unavailable exact revisions are rejected. Missing unrelated
NF/session census is not invented or made a prerequisite for a scoped lifecycle archive read.

Even a fresh normal gate is **not** executor admission: `executionAuthorized` is always false
and `executorAvailability` is `not-observed`. Waiting-user is not completed, a no-op does not
prove all demand satisfied, and handoff/cleanup/abort remain exactly the authority's receipt.
Output dictionaries are detached; changing them cannot alter storage, snapshot pins or later reads.

## CLI

```console
python -B -m backend.onprem.operations.diagnostics.city_model read-lifecycle --definition city.json --profiles profiles.json --snapshot snapshot.json --snapshot-revision snapshot-42 --scenario-run-id run-7 --scenario-authority-db existing-rounds.db
```

`--scenario-authority-db` opens only an existing schema through `RoundServices.open_existing`.
The command never creates or migrates a database. Omitting the adapter returns unavailable;
no environment/default DB or latest-version fallback is used. Exit codes remain 0 for a known
read, 2 for unknown/error results, 3 for malformed/inaccessible input. Real subprocess tests
compare input and DB file bytes/mtime before and after both successful and unsuccessful reads.

## Remaining integration

The production snapshot collector that establishes the city/config/run-to-authority mapping
has **not** been commissioned. A caller-provided JSON snapshot is not live proof or independent
security authorization. Tests use real SQLite authority events with synthetic collector
evidence; they demonstrate read/identity/no-side-effect behavior, not live AI, cleanup or HA.
