# Audit WAL Storage

The gateway appends audit events to a local segmented WAL in `AUDIT_WAL_DIR`
(default `/var/lib/conflux/audit-wal`) and logs the resolved WAL directory path
at startup (`audit WAL ready`).

- Local Docker Compose mounts a named volume (`audit-wal`) at that path.
- A Kubernetes `emptyDir` volume is lost on pod eviction or restart; that mode
  is acceptable only for non-durable best-effort telemetry.
- Production deployments with durable audit requirements must use a
  PersistentVolume or a StatefulSet with `volumeClaimTemplates`.
- Losing the WAL can lose unshipped events. Losing the ack offset only causes
  replay; Postgres `ON CONFLICT` on event identity keeps delivery idempotent.
- Bounds: `EVENT_QUEUE_SIZE`, `EVENT_WAL_MAX_BYTES`; when Postgres is down the
  WAL grows to its bound and shipping resumes automatically with backoff.
- Distributed WAL replication is explicitly out of scope.
