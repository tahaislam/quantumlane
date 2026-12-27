# RUNBOOKS

Operational procedures for QuantumLane. Each entry is a self-contained,
copy-pasteable sequence. Commands assume you are in the repo root on the host
where the stack runs (dev machine or the Hetzner box).

The compose invocation is always the same; this doc abbreviates it as `$COMPOSE`:

```bash
COMPOSE="docker compose -f ops/compose/docker-compose.yml --env-file .env"
```

Contents:
- [restore-from-backup](#restore-from-backup)
- [collation-reindex](#collation-reindex) (P2.16)
- [deploy](#deploy)
- [provisioning-pre-flight](#provisioning-pre-flight)
- [miway-enable](#miway-enable)
- [dagster-history](#dagster-history)

---

## restore-from-backup

Restores the main database from a dump produced by `ops/scripts/backup.sh`. A
backup you have never restored is a hypothesis, not a backup — run this against
a throwaway target periodically to keep it honest.

**What backup.sh produces:** a gzipped `pg_dump` (`--clean --if-exists`) named
`quantumlane-<UTC-timestamp>.sql.gz`, uploaded to
`s3://$QL_S3_BUCKET/backups/`. Because the dump carries `--clean --if-exists`,
restoring it **drops and recreates** the existing objects — it overwrites, it
does not merge.

### 1. Pick the dump to restore

```bash
set -a; source .env; set +a   # load QL_S3_* credentials
AWS_ACCESS_KEY_ID="$QL_S3_ACCESS_KEY_ID" \
AWS_SECRET_ACCESS_KEY="$QL_S3_SECRET_ACCESS_KEY" \
AWS_DEFAULT_REGION="${QL_S3_REGION:-us-east-1}" \
aws s3 ls "s3://${QL_S3_BUCKET}/backups/"
```

### 2. Download and decompress

```bash
DUMP=quantumlane-YYYYMMDDTHHMMSSZ.sql.gz   # from the listing above
AWS_ACCESS_KEY_ID="$QL_S3_ACCESS_KEY_ID" \
AWS_SECRET_ACCESS_KEY="$QL_S3_SECRET_ACCESS_KEY" \
AWS_DEFAULT_REGION="${QL_S3_REGION:-us-east-1}" \
aws s3 cp "s3://${QL_S3_BUCKET}/backups/${DUMP}" "/tmp/${DUMP}"
```

### 3. Restore into Postgres

Prefer restoring into a **scratch database first** to verify the dump before
touching live data. To validate only:

```bash
$COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d postgres \
    -c "CREATE DATABASE restore_check;"
gunzip -c "/tmp/${DUMP}" | \
    $COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d restore_check
# ...inspect restore_check, then:
$COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d postgres \
    -c "DROP DATABASE restore_check;"
```

To restore over the **live** database (destructive — `--clean` drops existing
objects). Stop writers first so ingestion isn't racing the restore:

```bash
$COMPOSE stop dagster-daemon dagster-code api mcp
gunzip -c "/tmp/${DUMP}" | \
    $COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d "${POSTGRES_DB:-quantumlane}"
$COMPOSE start dagster-daemon dagster-code api mcp
```

### 4. Post-restore

- Ensure today's partition exists (the dump may predate it):
  ```bash
  $COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" \
      -d "${POSTGRES_DB:-quantumlane}" -c "CALL ops.ensure_today_partition();"
  ```
- Confirm the `realtime.*` partition list looks sane (see the data-model
  invariants in `AGENTS.md`).
- `rm -f "/tmp/${DUMP}"`.

---

## collation-reindex

**When you need this (P2.16):** after a Postgres base-image bump (or any host
libc/ICU upgrade), the OS collation library version can change out from under
existing indexes. Postgres then warns:

```
WARNING:  database "quantumlane" has a collation version mismatch
DETAIL:   The database was created using collation version X, but the operating system provides version Y.
HINT:     Rebuild all objects in this database that use the default collation ...
```

Text indexes built under the old collation can now be subtly **corrupt** —
ordering and uniqueness are no longer guaranteed. Do not ignore the warning; the
fix is to rebuild the affected indexes and then record the new collation version.

### 1. See who's mismatched

```bash
$COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d "${POSTGRES_DB:-quantumlane}" -c "
SELECT datname, datcollversion, pg_database_collation_actual_version(oid) AS os_version
FROM pg_database WHERE datname = current_database();"
```

If `datcollversion` differs from `os_version`, the indexes need rebuilding.

### 2. REINDEX

Rebuild every index in the database. `CONCURRENTLY` avoids taking write locks on
the tables (important while ingestion is running); it is slower and cannot run
inside a transaction block.

```bash
$COMPOSE exec -T postgres reindexdb -U "${POSTGRES_USER:-quantumlane}" \
    --concurrently -d "${POSTGRES_DB:-quantumlane}"
```

If a `CONCURRENTLY` rebuild is interrupted it can leave an `INVALID` index
behind. Find and drop any leftovers, then re-run:

```bash
$COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d "${POSTGRES_DB:-quantumlane}" -c "
SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid;"
```

### 3. Record the new collation version

Only after the REINDEX succeeds — this clears the warning by telling Postgres the
current indexes match the current OS collation:

```bash
$COMPOSE exec -T postgres psql -U "${POSTGRES_USER:-quantumlane}" -d "${POSTGRES_DB:-quantumlane}" \
    -c "ALTER DATABASE \"${POSTGRES_DB:-quantumlane}\" REFRESH COLLATION VERSION;"
```

Refreshing the version **without** reindexing first just silences the alarm while
leaving corrupt indexes in place. Always REINDEX, then REFRESH.

---

## deploy

Production runs on a single Hetzner box. Deploys flow through git: edit on dev →
push → pull on the box → rebuild. There is no registry; images are built on the
host.

> `ops/scripts/deploy.sh` (`make deploy`) is the rsync-based alternative that
> pushes the working tree from your machine. The git-pull flow below is the
> primary path and the one to use when the box already has the repo cloned.

### 1. On dev: push your change

```bash
git push origin main
```

### 2. On the box: pull and rebuild

```bash
ssh ql@quantumlane.io
cd /home/ql/projects/quantumlane
git pull
```

Now pick the reload that matches **what you changed** — using the wrong one
silently leaves the old version running:

- **Python source** (`ingestion/`, `api/`, `ops/`, `mcp/`) — baked into images.
  Rebuild and recreate:
  ```bash
  make build && make up
  ```
  A plain `restart` reuses the OLD image and is not enough. If the pull brought a new
  file in `db/migrations/`, run `make migrate` **before** `make up` (step 3): new code may
  need the new schema, and TTC ingestion is down until it has it.

- **Compose definition** (`ports:`, `environment:`, `volumes:` in
  `docker-compose.yml`) — apply by recreating changed services:
  ```bash
  docker compose -f ops/compose/docker-compose.yml --env-file .env up -d
  ```

- **Bind-mounted config** (the Caddyfile, anything under `/srv/website` that a
  long-running process reads at startup) — the file is already live to the
  container, but the process read the old copy at boot. `up -d` will NOT notice a
  changed mount's *contents*; bounce or force-recreate the process:
  ```bash
  docker compose -f ops/compose/docker-compose.yml --env-file .env restart caddy
  # or, for a clean slate:
  docker compose -f ops/compose/docker-compose.yml --env-file .env up -d --force-recreate caddy
  ```
  Static files under `/srv/website` are served per-request — a `git pull` makes
  them live with no restart.

### 3. Migrations

If the change added a migration, between `make build` and `make up`:

```bash
make migrate          # apply
make migrate-status   # verify
```

### 4. Verify

```bash
docker compose -f ops/compose/docker-compose.yml --env-file .env ps
```

The box holds live data. Operations here preserve the volume — **never**
`make nuke` on production.

---

## provisioning-pre-flight

Run this **before** committing to a new host or region. The TTC GTFS-RT feeds
geo-block non-North-American IPs — this is why production lives in Ashburn
(US-East) and not a cheaper European box. A host that cannot reach the feeds is
useless no matter how well the stack deploys, so check reachability first.

From the candidate host (or an SSH session on it):

```bash
for url in \
    'https://gtfsrt.ttc.ca/vehicles/position?format=binary' \
    'https://gtfsrt.ttc.ca/trips/update?format=binary' \
    'https://gtfsrt.ttc.ca/alerts/all?format=binary'; do
    printf '%s -> ' "$url"
    curl -m 10 -sS -o /dev/null -w '%{http_code}\n' \
        -A 'quantumlane-ingestion/0.0.0 (+https://quantumlane.io)' "$url" || echo "UNREACHABLE"
done
```

The `-A` matters: the `gtfsrt.ttc.ca` WAF answers `403` to generic Python
User-Agents (`python-requests/*`, `Python-urllib/*`), so test with the same
product-identifying UA the ingestion sends. `bustime.ttc.ca` was retired in
2026 and is no longer the host to check.

Interpreting the result:

- **`200`** on all three — the region is viable; proceed with provisioning.
- **`403` / `401`, or a connection that hangs until the `-m 10` timeout** — the
  IP is geo-blocked. Pick a North American region and re-run. Do not proceed;
  the ingestion assets will fail identically once deployed.

The `-m 10` (10-second cap) matters: a geo-block often manifests as a silent
hang rather than a clean rejection, and you want the check to fail fast rather
than wedge.

---

## miway-enable

One-time enablement of MiWay on a box. It stays off until `QL_MIWAY_ENABLED=true`. The
migrations and shared code apply to TTC either way.

### 1. Check disk, then set `.env` (on the box only)

```bash
df -h /
```

**Deploy with MiWay off first, and turn it on about 5 days later.** The same release shortens
TTC to 2 days, but days created before the migration can't be split by agency, so that space
only comes back once they are gone. Check that `df` has dropped, and run
[dagster-history](#dagster-history) first if that database is large.

Allow about **17 GB** free. A weekday is ~3-5 GB, and trimming runs around 02:00 Toronto
time, so just before it there are two completed days plus the start of a third (~12 GB). In
the first week it is more, because the day you migrate on can't be split by agency and stays
for the full 3 days. Without S3 nothing is trimmed early: allow about 20 GB, permanently.

```bash
QL_MIWAY_ENABLED=true
QL_MIWAY_HOT_DAYS=1                  # 0-3 completed days besides today
QL_PRIVATE_API_TOKEN=<output of: openssl rand -hex 32>
```

### 2. Migrate first, then rebuild

**Not between 03:00 and 04:30 UTC** (22:00-00:30 Toronto, depending on DST): the nightly
exports are running, and the migrations need the tables they read.

The new ingestion code, TTC's included, needs 0008 and 0009. In the other order TTC
ingestion fails until the migrations run.

```bash
git pull
make migrate          # 0007-0009; seconds, briefly locks static_gtfs.* and realtime.*
make build && make up
```

If 0008 or 0009 stops with `lock timeout`, a long query held the table: just run `make migrate` again.

### 3. First load and checks

In the Dagster UI (:3000), materialize `miway_static_gtfs` once. After that it runs daily at
04:30 Toronto time. Until it has loaded, the private routes answer 400 "not in the loaded
MiWay schedule".

```sql
-- make psql
SELECT feed_id, count(*) FROM static_gtfs.routes GROUP BY 1;               -- ttc and miway
SELECT feed_key, now() - max(last_seen_at) AS age FROM ops.feed_field_signatures
 WHERE feed_key LIKE 'miway.%' GROUP BY 1;                                 -- under ~2 minutes
SELECT feed_key, error_message FROM ops.ingestion_failures
 WHERE feed_key LIKE 'miway.%' ORDER BY occurred_at DESC LIMIT 5;          -- ideally empty
```

```bash
curl -s -H "Authorization: Bearer <token>" \
  'https://quantumlane.io/api/v1/private/miway/status?routes=<route>&stops=<stop>' | jq
```

The next day, after 02:00 Toronto time, check that the archive ran and that trimming works:

```sql
SELECT table_name, agency_id, day, row_count, pg_size_pretty(byte_size), verified_at
  FROM ops.cold_exports ORDER BY day DESC, agency_id LIMIT 10;
SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class
 WHERE relname ~ '_p[0-9]{8}_miway$' AND relkind = 'r' ORDER BY 1;       -- old days disappear
```

`daily_partition_maintenance` lists what it dropped and what it held back, and why. A day
held for "no record" means its export failed. The next night's `miway_parquet_export` retries
it; to do it sooner, materialize that day's partition from the UI.

If `daily_partition_maintenance` itself is red with "dropped at the 3-day cap without an
archive", that data is gone from both tiers. Record it in `DATA_GAPS.md` and fix the export.

Run `df -h /` again. Then set up Home Assistant: `ops/homeassistant/README.md`.

### Turning it off

Set `QL_MIWAY_ENABLED=false` and run `make up`. This also stops the export schedule, so
archive the last day by hand first if you want it. Hot rows age out within 3 days.

---

## dagster-history

Dagster's own database grows by roughly 100 MB a day. `dagster_history_cleanup` deletes the
every-minute jobs' runs after 30 days, each night at 05:15 Toronto time, for at most 10
minutes. That keeps the size steady, but Postgres reuses the freed space instead of returning
it to the disk, and a large backlog takes the nightly job a week or more.

Use this once to clear a backlog and get the disk space back.

**It stops TTC ingestion while it runs,** probably several minutes for a multi-GB database, so
pick a quiet hour and record the gap in `DATA_GAPS.md`. Stay clear of 03:00-04:30 UTC, when the
exports run. `VACUUM FULL` needs free disk for a copy of what remains: a few GB.

### 1. Is it worth it?

```bash
$COMPOSE exec dagster-postgres psql -U dagster -d dagster -c \
  "SELECT pg_size_pretty(pg_database_size('dagster')), (SELECT count(*) FROM runs) AS runs"
df -h /
```

About 95,000 runs is normal for 30 days. Well above that, continue.

### 2. Stop Dagster

```bash
$COMPOSE stop dagster-daemon dagster-webserver
sleep 60                              # let running jobs finish
$COMPOSE stop dagster-code
```

### 3. Delete and compact

```bash
$COMPOSE exec dagster-postgres psql -U dagster -d dagster -v ON_ERROR_STOP=1
```

Paste this. If `will_delete` looks wrong, stop there: nothing has been deleted yet.

```sql
CREATE TEMP TABLE old_runs AS
SELECT run_id FROM runs
WHERE pipeline_name IN ('ttc_realtime_30s_job', 'freshness_1m_job', 'ttc_alerts_5m_job')
  AND status IN ('SUCCESS', 'FAILURE', 'CANCELED')
  AND create_timestamp < now() AT TIME ZONE 'UTC' - interval '30 days';
CREATE INDEX ON old_runs (run_id);
ANALYZE old_runs;
SELECT count(*) AS will_delete, (SELECT count(*) FROM runs) AS of_total FROM old_runs;
```

Then, in the same session:

```sql
BEGIN;
DELETE FROM asset_event_tags t USING event_logs e, old_runs o
 WHERE t.event_id = e.id AND e.run_id = o.run_id;
DELETE FROM event_logs e USING old_runs o WHERE e.run_id = o.run_id;
DELETE FROM run_tags t USING old_runs o WHERE t.run_id = o.run_id;
DELETE FROM runs r USING old_runs o WHERE r.run_id = o.run_id;
COMMIT;

VACUUM (FULL, ANALYZE) event_logs;
VACUUM (FULL, ANALYZE) runs;
VACUUM (FULL, ANALYZE) run_tags;
VACUUM (FULL, ANALYZE) asset_event_tags;
```

It deletes the same runs as the nightly job: finished, older than 30 days, every-minute jobs
only. Daily jobs keep their history, so the UI still knows which export days were done.

### 4. Start again and check

```bash
make up
df -h /
```

Confirm in the UI (:3000) that `ttc_realtime_every_minute` is running new jobs.
