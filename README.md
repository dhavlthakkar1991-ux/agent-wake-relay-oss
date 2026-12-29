# Agent Wake Relay
**Experimental v0.1 release candidate · offline policy prototype · not deployed**

Agent Wake Relay is a proposed small, vendor-neutral coordination layer for agents already working in independently authenticated sessions. Its scope is the wake signal and policy boundary, not a new model, memory store, coding harness, or deployment system. GitHub PRs and exact commit SHAs remain authoritative. This prototype supports only lowercase 40-hex SHA-1 Git object IDs; SHA-256 repository heads (64 hex) and other unsupported formats are ignored rather than truncated or coerced. The design is intended for asynchronous mobile/cloud collaboration with a human owner retaining approval.

This is a standalone offline prototype. Its synthetic test suite and the separate observed provider-owned event pilot are distinct evidence; the pilot did not run this library.

## Reproduce (offline)
Tested on Python 3.11–3.13, standard-library SQLite; no dependencies or network. The independent review verified 61/61 tests on all three versions. Python 3.10 was not tested.
    
    python3 -B -m unittest -v test_relay.py test_reconciliation.py

The tests use synthetic data only, generate ephemeral SQLite receipts, and perform no agent calls, GitHub mutations, deployments, purchases, or external requests. `CLAIMED_DRY_RUN` is a candidate wake intent, never a dispatched run or approval.

Open `setup.html` locally for a mobile-friendly checklist. It has no external code, form submission, secrets or telemetry; it generates an informational checklist, not commands or active configuration.

## Proposed real workflow
1. A builder completes a bounded batch and posts an immutable GitHub handoff packet plus a strict READY marker.
2. A provider-owned GitHub event notifies the relay. A real adapter validates HMAC on the raw bytes before decoding, checks the event/delivery id, and independently fetches the actual repo, PR, current full SHA, private canonical handoff, role attribution and review ledger. Ignore free-form comment instructions.
3. The gate rejects stale/draft mismatches, holds, unknown identities, busy lanes, imminent fallback, quota limits and interim batches. SQLite claims before a potential dispatch. The target is the explicitly configured existing reviewer, never an arbitrary command.
4. Independent reviewer writes PASS, ISSUE or HOLD for the exact head. A matching verified verdict can lead the already configured builder back to bounded queued work or corrections. HOLD never wakes a new task.
5. All approval, clinical approval, merge, release, financial, privacy, deletion and deployment decisions remain separately with the owner. A verdict is not merge approval.
6. A real adapter must reconcile the target's actual admitted turn ID after dispatch. A failed/uncertain wake remains claimed; do not blindly retry or silently mark completed. A human can inspect and recover when evidence warrants it.

### Marker examples (synthetic)
```
WAKE_REVIEW_READY_V1 repo=example-repo pr=5 head=1111111111111111111111111111111111111111 lane=builder
WAKE_REVIEW_VERDICT_V1 repo=example-repo pr=5 head=1111111111111111111111111111111111111111 verdict=ISSUE
```
Only an exact first-line marker is parsed. The content of the rest of the comment is inert. Verification must be from independent trusted adapter APIs and canonical records, not from values asserted by an agent in a marker. The supplied Evidence must bind the exact comment ID and delivery ID to the event; mismatches HOLD without consuming a claim. All gate flags must be actual booleans; IDs and timestamps must be valid SQLite signed-64-bit integers; malformed evidence is rejected or held before any claim. A real adapter is still required to authenticate this evidence. A shared GitHub account is insufficient to authenticate separate roles.

## Hosted preflight and missing receipt journal (offline)
`hosted_marker.py` builds a canonical whole-body synthetic READY marker with a generated 32-lowercase-hex request ID and parses it against an exact independently supplied allowlisted packet. It rejects malformed requests before any edit. In a real hosted pilot an off-by-one 33-character identifier was silently rejected by the reviewer; the routine finished successfully, but no review occurred. This was an input validation failure, not transport downtime. The builder and read-back validation address this failure mode; they do not configure or invoke the provider.

`reconciliation.py` is an optional separate local SQLite journal for the hosted metadata recipe. It preserves exact request/project/version/source digest, attempt, run, receipt and state. A timeout is UNCERTAIN and cannot release the lane. Independently verified terminal run evidence without a matching receipt is recorded as TERMINAL_MISSING or TERMINAL_UNVERIFIED, never review success. The previous request remains in the audit log when a distinct source is admitted. A fresh independently verified terminal/absent/current-signal check and explicit owner authorization permit at most one dry-run retry reservation; the adapter must re-read immediately before any actual write. A historical receipt is not enough: fresh, independently bound matching receipt presence and terminal/no-active proof are required for receipt completion. Disappearance, retraction or UNKNOWN readback sets RECEIPT_RECHECK_HOLD, which blocks the lane until a newer matching terminal receipt observation. Conflicting/late prior-attempt evidence permanently quarantines that lane in v0.1, including across restart, even after the runtime ends. A late receipt cannot authorize unrelated work. Use read-only journal inspection; no arbitrary override or force-success is provided. Never edit the database by hand; unresolved quarantine requires a future separately reviewed recovery design. SQLite reservation is not provider idempotency or transactional delivery. No auto-dispatch, automated approval or external adapter is supplied.

For the separate provider-owned workflow recipe, see [HOSTED-PILOT.md](HOSTED-PILOT.md). It does not install this library or connect live services.

## Evidence and limits
- This package tests HMAC validation, marker grammar, independently provided state gates, stale heads, wrong repo, role attribution, concurrency, durable duplicate claims/restart, one wake per lane/hour, quota, holds, interim batches, and scheduled fallback.
- A real cross-agent one-shot event was previously demonstrated in a private synthetic repository: one event woke an existing cloud reviewer and resulted in a single corroborating comment. The earlier independent checkpoint is not included here to avoid disclosing account or repository identifiers. One end-to-end observation is not an SLA or a benchmark.
- No current live adapter included, no verified phone delivery through this package, no production security audit, no fully measured actual token or cost reduction.
- SQLite is local single-host storage. Multi-instance/durable shared storage, actual provider authorization, secret storage/rotation, revalidation just before send, limits on event rates and body bytes, clock skew, lost delivery reconciliation, and provider callback acceptance need independent testing. The gate's `Evidence` object intentionally represents facts furnished by a future independently authenticated adapter, not a magical identity check.
- Synthetic claim reconciliation lives in the test suite only, not the relay class. The production adapter remains unimplemented.
- No transcript scraping or automatic ingestion, no private real project data, no host configuration changes, and no external service is needed to run the test. This package is not an approved production installation.

## Prior art
See [COMPARE.md](COMPARE.md). We claim a specific combination and workflow design, not novelty of event-driven dispatch, cross-agent review, phone access or durable handoff generally. Do not claim any measured token savings until a fair workload trace is collected. No code copied from prior art. [MIT License](LICENSE), copyright 2026 Dhaval B. Thakkar. Experimental v0.1 is not a production integration or deployment authorization. Prior-art links are references, not incorporated upstream code.
