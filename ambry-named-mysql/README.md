# Named delete manifests

Each manifest stores the ordered child IDs of one immutable metadata blob in a single MySQL row. Its primary key is
`(account_id, container_id, blob_name, version)`, the same key that identifies the named version. The root ID identifies
the source of the list; repeated child IDs retain their positions. Prepare the lists in memory. Persist every complete
manifest and retire the named versions in one transaction. A crash before commit leaves neither a manifest nor a
retirement.

`prepareRetirement` resolves the account and container once and reserves one request per named DB instance before
invoking the descriptor supplier. Supply the exact named versions and roots, and defer descriptor work to the supplier.
Preparation, publication, and receipt checks block; run them off the event loop. There is no payload queue. Close the
handle on all paths: while it is open, a second request is rejected as unavailable. The 32 MiB limit is on encoded child
bytes, not peak heap: allow for encoding buffers, supplier memory, and JDBC packet buffers. Publication or confirmation
can also occupy one connection from the same pool as ordinary requests, outside the transaction executor.
`RetirementWriterBusyCount` records admission rejections; use it with heap and writer load before changing concurrency.

Use the same handle to publish, to check its receipt after an uncertain result, and to retry. Each call checks out an
idle, autocommit `REPEATABLE READ` session from the configured local writer pool and starts a fresh transaction.
Publication and confirmation require a fixed Connector/J connection with reconnect disabled. The retirement checkout
caps socket reads at five seconds and restores the previous timeout before returning a healthy connection. Do not set a
pool-wide `socketTimeout` for retirement. Socket or communications failures discard the checkout without a rollback
attempt; an interrupted commit is still an unknown outcome. Configure bounded pool checkout and descriptor fetches.
The read timeout is not an end-to-end deadline, and closing the handle does not interrupt an active call.
`RetirementConnectionFailureCount` tracks retirement transport failures separately from ordinary named DB connections.

A matching receipt confirms the commit; it does not authorize cleanup. No match means the commit was not observed, not
that it rolled back. A replay whose read snapshot predates a concurrent commit can still reject if replacements now
exceed the range cap; confirm again in a fresh transaction. If the original inputs are unavailable, stop. Never resolve
the current name to reconstruct the request or use the router's ordinary delete.

A reader with a saved tuple can recover the published list after a restart without fetching the original root.
Configure the reader data source for `READ COMMITTED` or stronger on every checkout.
A pool shared with the publisher must use `REPEATABLE READ`; readers do not change its isolation. Distinct roots can
reference the same child; finding its ID does not authorize deletion.

## Compatibility and limits

Retirement requires one authoritative InnoDB writer for the name range, soft deletes, and `REPEATABLE READ` during
publication. It does not coordinate independent active-active writers.
Publication locks the indexed range of unfenced versions, including the gap for new inserts. Every live version needs a
matching manifest and must be READY. An elapsed legacy tombstone or expiry needs no manifest: the same transaction
preserves its timestamp and fences it against TTL finalization, without publishing cleanup work for it. Fenced rows no
longer count toward the limit of 32 unfenced versions per name. A name above that limit, or with an unrepresented live
version, fails without changing any row. Exclude such names from rollout until their history has been safely reconciled;
retrying unchanged input will not help. A publication supports at most 262,144 children across its versions (1 TiB at
4 MiB per child). Each descriptor has a one-byte length and at most 127 ID bytes: the largest encoded list is 32 MiB,
which requires `LONGBLOB` rather than `MEDIUMBLOB`. At the child-count limit, 34-byte V6 IDs yield 8.75 MiB and
58-byte V5 IDs with canonical UUIDs yield 14.75 MiB. The accepted V5 string form can reach 127 bytes per ID; 32 MiB
is the format limit, not a typical Liquid payload. Before enabling publication, round-trip a maximum-size binary
payload through the deployed JDBC connection and check `@@session.max_allowed_packet` on writers and failover targets.
Connector/J 8.0.21 with client-side prepared statements rejected a synthetic 32 MiB body at a 64 MiB packet limit:
the measured query exceeded 64 MiB before transmission. The same bytes round-tripped with server-side prepared
statements at 64 MiB and with either mode at 128 MiB on local MySQL 8.0.46. These are tested configurations, not
production settings. Check the client limit as well as MySQL and replication limits on each deployment.
Measure binlog growth, replica lag, transaction size and backup growth under a representative workload. A root ID and
hash cannot recover descriptors if the raw root expires or becomes unreadable. Storing descriptors separately would
require keeping that object available and reconciling its lifecycle with MySQL publication. There is no manifest purge
in this path; retention and safe removal must account for receipt recovery, replica progress and reclamation.

## Installing or resuming the migration

**Defer production DDL until the activation prerequisites below are ready.** Nothing installs automatically, but once
installed the triggers run on ordinary writes even with manifests disabled. A missing definer or missing privileges
can break named PUT, TTL finalization and soft DELETE.

**Before production DDL**, rehearse in staging using the production MySQL version, roles and session isolation for each
operation. Run the same representative PUT workload in three states: before applying the migration, after installing the
triggers with publication disabled, and alongside publication. Compare the first two runs to measure the migration's
cost to ordinary PUTs; compare the last two to measure the additional cost of concurrent publication. After installing
the triggers, also run publication alone as its baseline for the mixed run. Start each publication workload with
equivalently seeded, unpublished named versions: replaying a committed request skips the manifest insert. Record
latency, lock waits, timeouts and other errors separately for each operation. Do not start production DDL if either
operation exceeds its rollout limits. Separately probe unrelated accounts and neighboring keys by holding a PUT and a
retirement open in turn. Report these deliberate waits outside the representative workload measurements.

From `ambry-named-mysql/src/main/resources`, set `DB` to the approved writer's named-blob schema. Use separate mysql
options files: `MYSQL_CNF` for schema DDL and `DEFINER_CNF` for the durable service account that will own the trigger.
The trigger file uses MySQL's implicit `DEFINER=CURRENT_USER`. Before installation, confirm the matched `user@host`
is the intended permanent account, **not** a personal or temporary migration identity. Have the DBA verify on every
writer and promotion candidate that this account exists and retains `TRIGGER`, `SELECT` and `UPDATE` on `named_blobs_v2`
and the privileges required for locking reads on `named_blob_manifests_v1` for the triggers' lifetime.
Use the approved trigger-install process for the server's binary logging configuration.

```sh
mysql --defaults-file="$DEFINER_CNF" --database="$DB" -e 'SELECT CURRENT_USER(), DATABASE(); SHOW GRANTS'
```

On a fresh installation, check each result before continuing. The column addition is `INSTANT`; even the `INPLACE`,
`LOCK=NONE` index build needs a metadata lock to finish. Schedule a rollout window and monitor lock waits and replica
lag. Bound each metadata-lock wait, not the index build duration, with a five-second **session** timeout. Use the same
timeout for every retry. Do not use a table-copy fallback.

```sh
mysql --defaults-file="$MYSQL_CNF" --database="$DB" --init-command='SET SESSION lock_wait_timeout=5' \
  < NamedBlobManifestV1.ddl
mysql --defaults-file="$DEFINER_CNF" --database="$DB" --init-command='SET SESSION lock_wait_timeout=5' \
  --delimiter='//' -e 'SOURCE NamedBlobManifestTupleGuardInsertV1.sql'
mysql --defaults-file="$DEFINER_CNF" --database="$DB" --init-command='SET SESSION lock_wait_timeout=5' \
  --delimiter='//' -e 'SOURCE NamedBlobManifestTupleGuardUpdateV1.sql'
mysql --defaults-file="$DEFINER_CNF" --database="$DB" -e 'SHOW CREATE TRIGGER named_blob_manifest_tuple_guard_ins_v1\G'
mysql --defaults-file="$DEFINER_CNF" --database="$DB" -e 'SHOW CREATE TRIGGER named_blob_manifest_tuple_guard_upd_v1\G'
```

Compare both guard bodies with the shipped SQL and both definers with the approved service account before installing
the fence. Install the fence last: the publisher checks its effect, but cannot detect a missing tuple guard.

```sh
mysql --defaults-file="$DEFINER_CNF" --database="$DB" --init-command='SET SESSION lock_wait_timeout=5' \
  --delimiter='//' -e 'SOURCE NamedBlobRetirementFenceV1.sql'
mysql --defaults-file="$DEFINER_CNF" --database="$DB" -e 'SHOW CREATE TRIGGER named_blob_retirement_fence_v1\G'
```

The delimiter keeps each compound trigger intact in the mysql client; JDBC installers send each trigger file as
one statement. After installation, complete the [activation checklist](#migration-activation-checklist).

**On any error or lost connection, do not rerun the file.** Each successful DDL statement has already committed.
Wait for any in-flight DDL to finish. Inspect `SHOW CREATE TABLE` for the manifest table and `named_blobs_v2`, and
`SHOW CREATE TRIGGER` for each installed trigger. Compare definitions in installation order: manifest table and composite
primary key, fence column, ordered unfenced-version index, insert guard, update guard, then retirement fence. Keep
publication disabled if the fence is already present without both guards. Stop on any conflicting
definition. Fix the cause, resume at the first missing statement using the timeout above, and run only the missing
steps in order. If the fence is missing, install any missing tuple guards, then verify **both** guard bodies and definers
as on a fresh install before creating the fence. An index build can finish scanning the table and still time out waiting
for its final metadata lock.
If the column exists but the index does not, have the owners finish any long-running transactions holding the lock
before retrying `ALTER TABLE ... ADD INDEX`; each retry rebuilds the index. After resuming, complete the same
[activation checklist](#migration-activation-checklist).

### Migration activation checklist

- On every writer and promotion candidate, compare `SHOW CREATE TRIGGER` for both tuple guards and the retirement fence
  with the shipped bodies and approved definer. Keep publication disabled on any mismatch. A successful retirement
  does not verify either guard.
- On each writer, connect **as the application account**. In one transaction insert an approved disposable named
  version, finalize its TTL by exact primary key, verify one row changed to READY with `deleted_ts IS NULL`, and roll
  back. Verify the fixture row is absent afterward. Never use a customer row; stop on any error.

## Single-object named DELETE

`frontend.named.blob.retirement.namespace` defaults to empty. If set to one `account/container`, authorized native and
S3 single-object named DELETEs for that namespace use retirement instead of the legacy named and router DELETEs. The
writer refuses publication unless `mysql.named.blob.honor.retirement.fence` is enabled. Batch, dataset, and S3
`versionId` DELETEs are rejected for the selected namespace; multipart aborts and raw-ID DELETEs do not use this path.

The frontend uses one worker with no queue. Under the DB's admission permit, it selects exact live versions from the
local writer, closes the selection transaction, and fetches only their root metadata by ID. The router bypasses its
negative cache and checks the remaining child budget before allocating the decoded list. Publication rechecks the full
name range under lock. If the commit reply is lost, the same request checks only its exact receipt. A missing or
unreadable receipt returns an error, not success.

### Pausing named DELETE

Keep `frontend.named.blob.retirement.namespace` set and set `frontend.named.blob.retirement.paused=true` on each serving
frontend. The pause defaults to `false` and is read at startup. A frontend configured to pause without a namespace fails
to start. A paused frontend rejects authorized single-object named DELETEs in that namespace with HTTP 405 before
selecting roots, publishing a manifest, or invoking legacy DELETE. Nonmatching namespaces are unchanged. Clearing the
namespace restores legacy physical DELETE; it is not a pause mechanism. The pause does not change fence-aware serving or
cleaner exclusions.

The startup pause does not drain an existing frontend: the worker has no shared preparation deadline, and shutdown
does not wait for it. Before enabling publication, provide and rehearse a per-process drain signal that counts admitted
retirements until publication and any receipt recovery finish. An HTTP 405 from a replacement frontend proves only that
the replacement is rejecting new DELETEs.

Block incoming named DELETEs for the namespace during the rollout. Before restarting each frontend, confirm that no
previously forwarded DELETE can still reach admission, then verify a fresh zero in-flight reading from that process.
Keep the writer available while work drains. If the drain cannot be verified, keep ingress blocked and do not restart
the frontend as part of the pause rollout.

Before lifting the block, confirm every serving frontend returns 405 for native and S3 DELETE of a disposable live name
without changing the name or its manifest rows. Verify fence-aware reads and cleaner exclusion remain in effect. Resume
by setting `frontend.named.blob.retirement.paused=false` with the same namespace only after the remaining activation
gates are met. Direct DELETE callers still need the separate gate below.

## Before enabling publication

The database operations alone are not safe to activate. In addition to the DELETE and cleaner gates below:

- Rehearse the pause above. Verify that clients and intermediaries will not automatically replay ambiguous DELETEs:
  a new HTTP request may target a replacement.
- After verifying the migration on every read endpoint, enable `mysql.named.blob.honor.retirement.fence` on every
  frontend before publishing any retirements. It defaults to `false`, so readers can run against the original schema.
  When enabled, ordinary and include-expired GET return `Deleted` for a fenced version even if the frontend clock is
  behind. Include-deleted and include-all GET return the selected root. Prefix and no-prefix LIST hide a fenced
  selection without falling back to an older live row. A PUT whose version does not sort above the name's fence
  returns `ServiceUnavailable` without inserting and increments `FenceAwarePutVersionRejectedCount`. Retry a
  generated-version PUT once the frontend clock catches up.
- Use a direct, single-host Connector/J writer with automatic reconnect disabled and no intermediary that multiplexes
  backend sessions. Fence-aware PUT rejects multi-host drivers and reconnect modes rather than allowing the probe and
  INSERT to run on different sessions. With the flag on, the factory configures all writable endpoint pools, including
  remote pools used for GET fallback, to reset isolation to `REPEATABLE READ`. It also sets that isolation explicitly
  on each new physical connection to clear any next-transaction override from server initialization. Leave the isolation
  setting unspecified (`TRANSACTION_NONE`) or choose `TRANSACTION_REPEATABLE_READ`; other values prevent pool startup.
  Do not set a next-transaction override after initialization: the session default does not reveal it.
- Fence-aware PUT requires autocommit on and no active transaction. Before the non-upsert existence check or any
  INSERT, it reads the server's autocommit and isolation settings and checks the transaction status in the same
  response: `START TRANSACTION` leaves autocommit on. A rejected checkout is discarded without committing, resetting
  autocommit, or returning its transaction to readers. At `READ COMMITTED`
  the fence lookup can finish before a concurrent publication commits, even though the insert itself waits.
  Even without retirements, concurrent PUTs to the same name or adjacent new names can deadlock in the same index gap.
  On a confirmed InnoDB deadlock (`1213/40001`), an upsert retries the same conditional INSERT once, then returns
  `ServiceUnavailable` if it deadlocks again. A create-only victim returns `ServiceUnavailable` immediately: its
  existence check is stale. Neither a lock timeout nor an unknown commit outcome is retried. Monitor
  `FenceAwarePutDeadlockCount` for every victim, including recovered upserts. `NamedBlobDBInsertErrorCount` counts
  the deadlock only if it is returned to the caller. Monitor `FenceAwarePutSessionRejectedCount` for rejected checkouts.
  `ConnectionCloseErrorCount` counts failed cleanup steps, not distinct checkouts. If reset and discard both fail,
  one checkout increments it twice, even with the flag off. Ambry logs discard failures it sees; physical close
  failures handled inside Hikari are not included.
- These checks cover named PUT only. Validate manifest publication separately on a fixed physical session with
  autocommit **off** and verified `REPEATABLE READ` isolation.
- Every serving endpoint, cross-datacenter GET fallback, and promotion candidate must have applied all acknowledged
  retirement transactions, not just the migration. A local `NotFound` can send GET to another datacenter. If an
  endpoint cannot prove its applied position, exclude it from reads, retries, and promotion.
- Before reclaiming any data, verify that every replica eligible to serve or be promoted has applied the retirement
  transaction (both the manifest and the named-version fence), even if the client never received the commit reply.
  Exclude replicas from serving and promotion until their applied position proves they include that transaction. If
  failover cannot enforce this rule, keep reclamation disabled: a stale replica could serve a name whose data is gone.
- Before enabling the flag, compare flag-on and flag-off LIST plans and first- and later-page latency on representative
  large containers, with and without a prefix. Check the deployed SQL option, rows examined, and query timeouts. Also
  measure PUT latency, deadlocks and 503s under same-name and sequential-name contention. The integration fixture is not
  a load test.
- Admit only namespaces that will stay within the version limit **with cleanup excluded**. PUT keeps older versions:
  an initial permanent PUT and 32 overwrites can leave 33 unfenced rows. Even below the limit, a live non-composite
  version cannot supply a composite manifest. Restrict writes accordingly or reconcile history safely first.
- Before enabling reclamation, give the worker indexed discovery of committed publications or durably record the
  exact tuples before retirement. A process-local list is lost on restart; a saved tuple is actionable only after
  publication.

Before publishing the first manifest, route all frontend and direct named DELETE callers away from legacy DELETE for the
enabled namespace, or reject those requests. Also exclude its account or container from `NamedBlobsCleanupRunner` on
every runner, for both stale cleanup and purge. Drain in-flight requests, cleaner batches already selected, and their
router deletes. Either path can send a root to the router, which can eagerly delete shared children. If the exclusion
cannot be guaranteed (for example, the runner cannot resolve the account), keep the cleaner stopped.

On rollback, pause publication but retain fence-aware reads, the DELETE gate, cleaner exclusion, database fence,
index, and published evidence. Do not send affected traffic or cleaner work to an old binary that cannot honor those
gates.

This path does not retire raw parent IDs, establish exclusive ownership of chunks, schedule cleanup, or reclaim space.
Those are separate prerequisites for reclamation.
