# Enterprise development deployment

This Compose profile exercises the implemented admission foundation: PostgreSQL migrations,
authenticated API, immutable local object adapter, and leased worker. It is a development/pilot
profile, not an HA, mTLS, managed-object-storage, backup, RLS, or fleet-scale certification.

Set the database secret and a machine credential in the invoking environment. The API configuration
contains only the token digest, while the agent receives the original token:

```bash
export RANKLENS_POSTGRES_PASSWORD='replace-with-a-random-secret'
export RANKLENS_AGENT_TOKEN="$(openssl rand -hex 32)"
export RANKLENS_AGENT_TOKEN_SHA256="$(printf %s "$RANKLENS_AGENT_TOKEN" | shasum -a 256 | cut -d ' ' -f 1)"
export RANKLENS_MACHINE_CREDENTIALS_JSON="{\"agent-primary\":{\"token_sha256\":\"$RANKLENS_AGENT_TOKEN_SHA256\",\"tenant_id\":\"tenant-a\",\"clusters\":[\"cluster-a\"],\"permissions\":[\"segments:write\"],\"expires_at\":\"2027-01-01T00:00:00Z\"}}"
docker compose -f deploy/compose.yaml up --build
```

Use a separate credential with `telemetry:read` for read-only API clients, and grant
`retention:admin` only to identities allowed to manage retention. Grant `integrity:admin` only to
operators responsible for reviewing and closing protected-artifact incidents. Reserve `credentials:revoke` for
a separate security-administrator identity. That administrator can permanently revoke another
credential through the API without a restart; the tenant-scoped reason, actor, and time are retained
for audit, and a revoked credential ID must not be reused. Validity windows use offset-aware ISO-8601
timestamps, and overlapping old and new credentials support a controlled rotation. Removing a
credential from configuration still requires an API restart to take effect.

Report JSON and Parquet evidence exports use two separate identities. An approver with
`evidence:approve` creates a reasoned, one-time grant for an exact report revision and artifact;
the grant expires after 1 minute to 24 hours. A different identity with `evidence:download` uses
the grant ID to retrieve the artifact. Before it is consumed, an approver can cancel the grant with
an audited reason; exact cancellation retries are safe. The API rejects self-approved, cancelled,
expired, and reused grants, and exposes tenant-scoped grant history to approvers. Each successful delivery is checksum-verified, limited by
`RANKLENS_MAX_EVIDENCE_DOWNLOAD_BYTES` (64 MiB by default), and recorded with its tenant, cluster,
attempt, revision, digest, size, credential, and time. Download history is available only within the
same authenticated tenant and cluster. Keep both identities separate and retain the approval reason
with the incident or customer request that authorized the export. Keep the default size limit unless
the deployment has an approved memory and egress budget.

Each API process defaults to four in-flight downloads, with one per tenant.
Set `RANKLENS_MAX_CONCURRENT_EVIDENCE_DOWNLOADS` and
`RANKLENS_MAX_CONCURRENT_EVIDENCE_DOWNLOADS_PER_TENANT` to tune these limits.
If capacity is exhausted, the API returns HTTP 429 with `Retry-After`; the grant
remains available for a later attempt. Budget memory for buffered downloads in
each API process, including temporary copies during checksum verification.

Retention administrators can also create append-only cluster policy revisions. A new revision
applies to new attempts only, so later edits never silently rewrite an existing attempt's fixed
expiry. An administrator can migrate attempts from one named revision to another only through the
bounded preview/apply workflow, which confirms the exact candidate digest and records each
attempt's before/after assignment with an audit reason. Use a retention value of zero to disable
automatic expiry for new attempts in that cluster.

To route protected-artifact incidents to an operator system, configure
`RANKLENS_INTEGRITY_WEBHOOK_URL` with an HTTPS endpoint and
`RANKLENS_INTEGRITY_WEBHOOK_SECRET` with a secret of at least 32 characters on the worker. Incident
detection and resolution are first committed to a durable outbox, so a paging outage never blocks
the object audit. The worker retries with bounded exponential backoff and signs the exact JSON body
as `HMAC-SHA256(secret, timestamp + "." + body)` in `X-RankLens-Signature`; receivers should also
validate `X-RankLens-Timestamp` and deduplicate `X-RankLens-Event-ID`. Store the secret in the
deployment secret manager, not in Compose or source control. Integrity administrators can list
delivery state through the API and redrive a quarantined notification after correcting the route;
each redrive requires a reason and retains an immutable actor/time audit record.
The scoped notification summary reports backlog age, state counts, maximum attempts, and the last
successful delivery time so operators can attach their own paging objective without scanning rows.

For signing-key rotation, configure a bounded JSON key set in
`RANKLENS_INTEGRITY_WEBHOOK_KEYS_JSON` and select one key with
`RANKLENS_INTEGRITY_WEBHOOK_ACTIVE_KEY_ID`. The sender includes that safe identifier in
`X-RankLens-Key-ID` without exposing key material. Add the new key to the receiver first, deploy the
overlapping key set, switch the active ID, and remove the old key only after the receiver's replay
window closes. The single-secret variable remains supported as a legacy `legacy` key ID; do not
configure both forms together.

The API binds only to loopback on port 8080. Put a site-approved TLS/mTLS reverse proxy in front of
it before an agent connects from another host. Do not put the password, token, or credential JSON in this repository
or the Compose file. Production deployments must pin image digests, use a KMS/secrets manager,
replace the local object adapter with a verified storage adapter, configure PostgreSQL backup/HA and
RLS roles, enforce resource limits, and pass the release gates.

Run one local agent pass after creating a mode-0600 token file:

```bash
go run ./agent \
  --capture-dir ./captures/solver-a \
  --spool-dir ./agent-spool \
  --api-url http://127.0.0.1:8080 \
  --token-file ./agent.token \
  --cluster-id cluster-a \
  --attempt-id attempt-1 \
  --producer-id node-agent-1 \
  --max-spool-bytes 1073741824 \
  --once
```

The agent retains sealed segments until the API returns a `DURABLE` receipt and writes receipts
before reclaiming pending files. It rejects token symlinks, bounds summaries and individual
segments, and refuses new segments once the configured pending-spool byte budget is exhausted.
Set `--summary-reserve-bytes` below `--max-spool-bytes` to keep part of that quota
available for rank summaries. With the reserve enabled, the agent checks summaries
first and pauses detail collection at the lower quota. This reserves logical spool
space. The filesystem still needs free space for the spool and its journal.
The default transport is uncompressed NDJSON over HTTPS. After upgrading the API, use
`--compression gzip` to compress segments when it saves space. Existing queued segments
keep their original encoding. Protobuf/Zstandard, node-local
IPC/shared memory, service-manager packaging, mTLS enrollment,
and adaptive sampling remain open implementation work.

`--once` collects complete records up to the size observed when each event file is
opened, splitting large files into bounded segments. A partial final record stays
available for a later run. If the spool quota interrupts collection, the agent
exits with an error and preserves its cursor for the next run.

## Restore deletion reconciliation

Keep completed deletion tombstones in an independently protected backup path. Before allowing API
or worker traffic against a restored catalog, export the newest tombstone pages from the surviving
catalog and apply every page to the restored database. The command accepts its HMAC key only from a
regular mode-0600 file, writes new bundles without overwriting an existing file, and audits each
applied bundle by digest and operator identity:

```bash
ranklens-enterprise-recovery \
  --database-url "$RANKLENS_DATABASE_URL" \
  --secret-file /run/secrets/ranklens-tombstone-key \
  export --output tombstones-0001.json

ranklens-enterprise-recovery \
  --database-url "$RESTORED_RANKLENS_DATABASE_URL" \
  --secret-file /run/secrets/ranklens-tombstone-key \
  apply --input tombstones-0001.json --actor restore-operator
```

Repeat export with the returned cursor until it is null and retain evidence that every page was
consumed; an incomplete page set is not acceptable restore evidence. Applying a valid bundle immediately fences
restored attempts and queues physical cleanup through the normal deletion worker; exact bundle
replay is safe. An incomplete export, invalid signature, generation conflict, or failed cleanup
blocks restore acceptance.
