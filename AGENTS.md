# AGENTS.md — QuantumLane

Operational guidance for AI coding agents working in this repository. This file
documents what you **cannot infer** from the code: invariants, workflow traps,
and boundaries. Read it before planning any change.

---

## What QuantumLane is (one paragraph, not a tour)

A small, opinionated data platform ingesting public GTA transit data
(TTC GTFS-Realtime feeds) and serving it. Stack: Dagster (orchestration) +
PostgreSQL 16 / PostGIS + FastAPI + static HTML/Tailwind + Caddy (reverse proxy),
all in Docker Compose. Read `README.md` and `docs/ARCHITECTURE.md` for structure;
they're accurate. The rest of this file is the stuff that isn't written in the code.

---

## The Makefile is the interface — use it, don't bypass it

All common operations go through `make`. Do not invent raw `docker compose`
invocations when a target exists; the targets encode setup steps you will miss.

- `make up` — start the stack. **After starting, it waits for Postgres health
  and then calls `ops.ensure_today_partition()`.** Bypassing `make up` with a
  raw `docker compose up` skips that partition bootstrap and ingestion will fail
  on a missing partition.
- `make down` — stop the stack (preserves volumes / data).
- `make build` — build images.
- `make psql` — open psql against the main database.
- `make migrate` / `make migrate-status` — apply / inspect DB migrations.
- `make test` / `make lint` / `make fmt` — tests, ruff+mypy, autoformat.
- `make logs` / `make logs-ingestion` — tail logs.

The compose invocation is always:
`docker compose -f ops/compose/docker-compose.yml --env-file .env`
If you must call compose directly, use that exact form.

## CRITICAL WORKFLOW TRAP: rebuild after editing source

`make up` does **not** rebuild images. It starts whatever images already exist.
After editing any source under `ingestion/`, `api/`, or `ops/`, a plain
`make up` will run the **old code** and your change will silently not take effect.

**Always rebuild after a source edit:**
```
make build && make up
```
or `docker compose -f ops/compose/docker-compose.yml --env-file .env up -d --build`

This has burned us. Symptom of forgetting: change code, run the asset, and
the behavior is identical to before — because the container is running the
pre-edit image. If a fix "isn't working," verify the image was rebuilt before
debugging the logic.

## Which reload command — depends on WHERE the change lives

The "my change didn't take effect" trap has three different correct fixes
depending on what you edited. This matters because the wrong fix silently
leaves the old version running:

- **Edited a bind-mounted config file** (the Caddyfile, anything under
  `/srv/website`) → the file is live to the container, but a long-running
  process already read the old version at startup. Bounce the process:
  `docker compose ... restart caddy`. (Closest analog to `systemctl restart`.)
- **Edited source baked into an image** (`ingestion/`, `api/`, `ops/` Python) →
  the code lives in the image, not on a mount. Rebuild and recreate:
  `make build && make up`. A plain `restart` reuses the OLD image — not enough.
- **Edited the compose definition** (`ports:`, `environment:`, `volumes:` in
  `docker-compose.yml`) → `docker compose ... up -d` applies it (recreates the
  changed services). `restart` does NOT pick up definition changes.
- **Unsure, or want a clean slate for one service** →
  `docker compose ... up -d --force-recreate <service>`.
- Files under `/srv/website` are bind-mounted and served per-request; edits are live on `git pull`, no restart needed.

Note: `docker compose up -d` only recreates containers whose **image or
definition** changed. It does NOT watch the *contents* of bind-mounted files —
so editing the Caddyfile and running `up -d` will leave the old Caddy container
running untouched. Use `restart caddy` (re-reads the mount) or `--force-recreate
caddy`. This is the same stale-process trap as the source-rebuild one, in a
different costume.

## Disk and Docker hygiene (production is small — 80 GB)

- **Never run `docker system prune -a` (or `-af`) on this project.** The `-a`
  flag removes all unused images, including the locally-built `quantumlane-*`
  images (dagster, ingestion, api) — they are NOT on any registry, so the next
  `make up` fails with "pull access denied." Use `docker system prune -f`
  (no `-a`) to reclaim space safely, or `docker builder prune -f` for build cache.
- If images do get wiped, recover with `make build` (or `up -d --build`).

---

## Data model invariants — do not violate these

- **Hot retention is 3 days at most** (some agencies less, see below). `daily_partition_maintenance` (in
  `ingestion/src/quantumlane_ingestion/assets/ops.py`) drops `realtime.*`
  partitions older than 3 days. The production box (80 GB) cannot hold more at
  observed ingest rates (~10 GB/day). Do not raise this without a plan for where
  the extra data goes. Long-term history belongs in the Iceberg cold tier
  (planned), not in a larger hot window.
- **Partitions are dropped, not detached.** Retention must `DROP TABLE`
  expired partitions (detaching first if still attached). A previous bug
  *detached without dropping*, leaking orphaned tables that are invisible to
  `pg_inherits`-based partition listings but still consume disk. If you touch
  retention, the partition must actually be dropped, and the logic must also
  sweep pre-existing orphans by name pattern (`{table}_pYYYYMMDD`) via `pg_class`.
- **Partition naming:** `{parent}_pYYYYMMDD`, e.g. `trip_updates_p20260531`.
  The maintenance job also pre-creates ~7 days of empty forward partitions so a
  missed run doesn't break next-day ingestion. Empty forward partitions are
  expected, not a bug.
- **All timestamps are `TIMESTAMPTZ`, stored in UTC.** Do not introduce naive
  datetimes or local-time storage anywhere.
- **Partition boundaries are by UTC day.** `ops.ensure_today_partition()` is
  idempotent and safe to call repeatedly; `make up` calls it on every start.

- **Agencies share the realtime and static tables.** `realtime.*.agency_id` and
  `static_gtfs.*.feed_id` hold the same QuantumLane source key (`'ttc'`, `'miway'`; empty
  `'go'` partitions also exist). Ids overlap between agencies: MiWay and TTC both have a
  route `1`. **Every query must filter on it.**
- **Static tables are LIST-partitioned by feed** (migrations 0007, 0008). A reload
  TRUNCATEs only its own `static_gtfs.<table>_<feed>` partitions; never TRUNCATE a parent,
  that wipes every agency. The old cross-table FKs are an orphan check inside the loader's
  transaction: keep it. A new feed needs a migration for its partitions plus an entry in
  `static_gtfs.KNOWN_FEEDS`.
- **Public surfaces are TTC-only; MiWay is private.** Public `/v1`, `/readyz`, the website
  and MCP filter to `'ttc'`. MiWay is served only by the token-gated, unlisted
  `/v1/private/miway/*` routes. Don't publish it before the City's open data terms have
  been read. An unfiltered `/readyz` would stay green on MiWay rows while TTC is dead.
- **Each realtime day is sub-partitioned by agency** (migration 0009):
  `trip_updates_p20260531` → `…_ttc`, `…_miway`, `…_other` (DEFAULT). Its shape is defined
  only in `ops.ensure_realtime_day()`; never write `CREATE TABLE … PARTITION OF realtime.*`
  elsewhere. Never DELETE to shorten retention: it frees no disk in a past day. Days created
  before 0009 have no slices and leave through the 3-day cap.
- **Each agency's days leave Postgres before the 3-day cap once archived**
  (`QL_TTC_HOT_DAYS`, default 2 completed days besides today; `QL_MIWAY_HOT_DAYS`, default 1).
  An agency slice may be dropped early **only** when `ops.cold_exports` holds a row with
  exactly its row count; that row is written only after the upload was read back. Don't
  weaken this check, and don't shorten retention by lowering `HOT_DAYS_MAX`: the gap between
  the two is the time left to fix a failed export. The 3-day cap still applies to everything,
  archived or not, but dropping an unarchived agency-day fails the maintenance run so that
  someone sees it.
- **Every job that runs more than once an hour must be in `HIGH_FREQUENCY_JOBS`**
  (`assets/dagster_history.py`), which bounds Dagster's own database. Dagster never deletes
  runs by itself; that filled the disk in August 2026.
- **S3 layout:** TTC keeps `<table>/dt=…`; every other agency is under `<agency>/<table>/dt=…`.
  Don't merge them: ids overlap, and existing TTC readers don't filter by agency.
- **MiWay shares TTC's every-minute run** (`ttc_realtime_30s_job`), as one asset with one
  quick attempt per feed. Don't give it its own per-minute schedule or retries:
  `max_concurrent_runs: 3` can't absorb them and TTC would starve.
- **MiWay rows without `vehicle_id` are not live.** They are trips with no bus yet, with
  predictions copied from the schedule. Never read them as "on time".
- **Poll liveness = `ops.feed_field_signatures.last_seen_at`.** For MiWay it advances only
  on a successful poll of a feed that isn't frozen. Don't derive liveness from row age:
  "no rows for this route" is normal at night.

## Cold tier / Iceberg (planned — V0.3.x)

When implementing the Postgres → Iceberg archival, the **archive must succeed
and be verified before the partition is dropped.** Wire it upstream of the
retention drop in the Dagster graph (archive → verify → drop). Dropping before a
confirmed archive reintroduces data loss. The drop logic itself is already correct.

---

## Boundaries — do not touch

- **`secrets/prod.env` and `.env`** — contain real credentials (DB passwords,
  AWS keys). Never read them into output, never commit them, never echo their
  contents. They are gitignored; keep it that way. `.env.example` is the
  committable template.
- **Never commit anyone's routes, stops or travel times** (docs, tests, examples, commit
  messages). The repo is public, and together they say where a person is and when. They
  live in `.env` and in Home Assistant's `secrets.yaml`.
- **Never commit secrets** of any kind — keys, tokens, passwords, connection
  strings with embedded credentials.
- **Migrations are append-only.** Add a new numbered migration; never edit or
  reorder an existing applied migration.
- **Don't add Spark/PySpark to anything yet** unless the task explicitly is the
  v0.3 lakehouse work. It's a deliberate, staged addition, not a casual import.

---

## Conventions

- **Python:** ruff for lint + format, mypy for types. Run `make lint` before
  considering work done. Type hints are expected on new code.
- **Dagster orchestrates everything.** Scheduled work is a Dagster asset/op, not
  a cron entry, not a standalone script invoked elsewhere. Spark jobs (when they
  exist) will be orchestrated by Dagster too — Dagster is not being replaced.
- **The API and any future MCP layer call the SAME data-access functions.**
  Don't reimplement queries in a second place; import the shared repo functions
  so the HTTP and MCP surfaces can't drift apart.
- **CI:** GitHub Actions runs lint + tests. `mypy` is currently advisory
  (`continue-on-error: true`); don't assume a green mypy gate.
- **Dagster UI** runs on port 3000 (dedicated port, not a Caddy subpath — subpath
  proxying collides with Dagster's absolute-path HTML).
- **Postgres reachability differs by where code runs.** Containers reach it at
  `postgres:5432` over the compose network. Host-side tooling (Spark scripts,
  local psql) reaches it at `127.0.0.1:5432` — published loopback-only in
  compose. Never publish it on `0.0.0.0`; dev and prod share this compose file,
  and a bare `5432:5432` would expose the production database to the internet.

## Verification — what "done" looks like

Before declaring a change complete:
1. `make build && make up` (rebuilt, not stale).
2. `make lint` passes (ruff clean; mypy advisory).
3. `make test` passes for the package you touched.
4. For ingestion/retention changes: confirm via `make psql` that the
   `realtime.*` partition list is what you expect (3 days + today + forward
   partitions, nothing older), and that no orphaned partition tables remain.
5. For production-affecting changes: state explicitly that they need a
   `git pull` + `make build && make up` on the Hetzner box, and that the box has
   live data (operations preserve the volume; never `make nuke` on production).

---

## Deployment shape (context, not a runbook)

Dev runs on the developer's machine; production runs on a single Hetzner CPX21
(x86, Ashburn US-East) — chosen because the TTC GTFS-RT feeds geo-block European
IPs. Production deploys flow through git: edit on dev → push → `git pull` on the
box → `make build && make up`. There is no separate registry; images are built
on each host.