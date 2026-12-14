# Audit Ledger (Phase 7)

Per-tenant tamper-evident hash chain in Postgres, anchored outside the database.
Telemetry is lossy-ok; audit events are durable.

## Design

- Entry: `tenant_id, seq, prev_hash, entry_hash, payload`; genesis `prev_hash` is 64 zero hex chars. `entry_hash = SHA-256(prev_hash || canonical_event)`; canonical serialization is deterministic compact JSON including `event_schema_version`, payload bytes stored verbatim.
- Appends occur only in the background shipper transaction: take `pg_advisory_xact_lock(hashtextextended(tenant_id,0))`, read the tenant tail, assign `seq`, insert in batches. Multi-replica safe; batching bounds lock hold. No sharding is implemented in this phase.
- Checkpoints: every `AUDIT_CHECKPOINT_EVERY_ENTRIES` or `AUDIT_CHECKPOINT_INTERVAL` sign `(tenant_id, seq, head_hash, timestamp)` with Ed25519. Private key comes from `AUDIT_SIGNING_KEY_PATH` (file only, never in DB/logs); `key_id` is stored and verified against a rotating keyring.
- Anchoring: every `ANCHOR_INTERVAL` build a stdlib SHA-256 Merkle tree over all tenant head hashes, sign the root, append `(anchor_seq, timestamp, root, tenant_count, signature)` to an `AnchorSink`, and store inclusion proofs in DB. Implemented sinks: append-only `O_APPEND` file and stdout. Object-store-with-object-lock and transparency-log sinks are documented deployment options only (not implemented). The sink must live outside the database host.
- Retention: `purge_audit_ledger` is the only delete path; it refuses without a signed retention checkpoint (also written to the anchor sink), deletes only the prefix up to it, and appends an `admin.retention` event in the chain. `auditverify` starts from the latest retention checkpoint.
- Replay: `auditverify --replay-decisions` verifies snapshot SHA-256 hashes, rebuilds the router from policy/pricing snapshots, feeds recorded routing inputs plus the recorded advisor recommendation (advisor is not re-executed), and compares provider, model, reason, and fallback chain.

## Threat model and limits

The ledger is tamper-evident, not immutable and not tamper-proof. Triggers, the INSERT-only `audit_writer` role, and signed checkpoints detect edits, deletes, reordering, truncated tails, forged checkpoint signatures, and unknown `key_id`. A party holding both database superuser access and the signing key can rewrite history, re-hash the chain, and re-sign checkpoints. External anchoring is the mitigation: the anchor file lives outside the database host, so old signed roots no longer match the rewritten head. Anchor-file tampering is detected by its own signatures. Lost keys or anchor files fail verification closed.

## Sharding trigger rule

Shard by `(tenant, shard)` only if measured sustained single-tenant append throughput (`benchmarks/gateway/phase7-ledger.txt`) is below the required peak event rate for a real tenant.
