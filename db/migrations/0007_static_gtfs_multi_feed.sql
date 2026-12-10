-- 0007_static_gtfs_multi_feed.sql
-- Make static_gtfs.* hold more than one agency's schedule (TTC + GO Transit).
--
-- Before: every table keyed on the bare GTFS id (route_id, stop_id, trip_id, ...)
-- and the loader TRUNCATEd all of them. A second agency would collide on keys and
-- wipe the first agency's schedule on every daily reload.
--
-- After:
--   * Every table gains `feed_id` — the QuantumLane source key, the same value as
--     realtime.*.agency_id ('ttc', 'go'). It is NOT the GTFS agency_id column, which
--     keeps whatever the feed itself publishes.
--   * Primary keys lead with feed_id: (feed_id, route_id), (feed_id, trip_id,
--     stop_sequence), ...
--   * Every table is LIST-partitioned on feed_id, one partition per feed
--     (routes_ttc, routes_go, ...). Same idea as the realtime tables' day
--     partitions, on a different axis: a feed's daily reload stays a metadata-only
--     TRUNCATE of its own partitions — no 4M-row DELETE, no bloat — and never
--     touches another feed's rows.
--
-- The existing tables are converted in place: each is renamed to its _ttc
-- partition, gains feed_id via a fast default (no table rewrite), and is ATTACHed
-- under a new partitioned parent. No data is copied.
--
-- Foreign keys trips.route_id -> routes and stop_times.stop_id -> stops are
-- DROPPED. With FKs between partitioned tables, TRUNCATE of one feed's referenced
-- partition demands truncating the whole referencing parent — i.e. every feed —
-- which defeats the point. The integrity they enforced moves into the loader as a
-- per-feed orphan check inside the load transaction (assets/static_gtfs.py), which
-- rolls the reload back exactly as the FK violation used to.
--
-- Index names: the existing secondary indexes stay on the _ttc partition with a
-- _ttc suffix; same-named partitioned indexes are created on the parents and
-- Postgres attaches the matching partition index instead of rebuilding it.
-- Primary keys are rebuilt (their column list changes) — seconds at TTC's size.
--
-- Run during a quiet window: it takes ACCESS EXCLUSIVE on static_gtfs.* for the
-- duration (API catalog reads block for those seconds; realtime ingestion is
-- unaffected — it never touches static_gtfs).

BEGIN;

-- 1. Drop the cross-table FKs (see header).
ALTER TABLE static_gtfs.trips DROP CONSTRAINT trips_route_id_fkey;
ALTER TABLE static_gtfs.stop_times DROP CONSTRAINT stop_times_stop_id_fkey;

-- 2. Convert each table. spec: table name, new PK column list, secondary indexes
--    (name, definition-suffix after "ON <table>").
DO $$
DECLARE
    spec RECORD;
    idx RECORD;
BEGIN
    FOR spec IN
        SELECT * FROM (VALUES
            ('agency',         'feed_id, agency_id'),
            ('routes',         'feed_id, route_id'),
            ('stops',          'feed_id, stop_id'),
            ('trips',          'feed_id, trip_id'),
            ('stop_times',     'feed_id, trip_id, stop_sequence'),
            ('calendar',       'feed_id, service_id'),
            ('calendar_dates', 'feed_id, service_id, exception_date'),
            ('shapes',         'feed_id, shape_id, shape_pt_sequence')
        ) AS t(tbl, pk_cols)
    LOOP
        -- Becomes the TTC partition.
        EXECUTE format('ALTER TABLE static_gtfs.%I RENAME TO %I', spec.tbl, spec.tbl || '_ttc');
        EXECUTE format('ALTER TABLE static_gtfs.%I DROP CONSTRAINT %I',
                       spec.tbl || '_ttc', spec.tbl || '_pkey');
        -- Fast default: metadata-only, existing rows read back as 'ttc'.
        EXECUTE format(
            'ALTER TABLE static_gtfs.%I ADD COLUMN feed_id TEXT NOT NULL DEFAULT %L',
            spec.tbl || '_ttc', 'ttc');

        -- New partitioned parent with identical columns.
        EXECUTE format(
            'CREATE TABLE static_gtfs.%I (LIKE static_gtfs.%I INCLUDING DEFAULTS) '
            'PARTITION BY LIST (feed_id)',
            spec.tbl, spec.tbl || '_ttc');
        -- Writers must state the feed; no silent default on the parent.
        EXECUTE format('ALTER TABLE static_gtfs.%I ALTER COLUMN feed_id DROP DEFAULT', spec.tbl);
        EXECUTE format('ALTER TABLE static_gtfs.%I ALTER COLUMN feed_id DROP DEFAULT',
                       spec.tbl || '_ttc');

        EXECUTE format('ALTER TABLE static_gtfs.%I ATTACH PARTITION static_gtfs.%I FOR VALUES IN (%L)',
                       spec.tbl, spec.tbl || '_ttc', 'ttc');
        EXECUTE format('CREATE TABLE static_gtfs.%I PARTITION OF static_gtfs.%I FOR VALUES IN (%L)',
                       spec.tbl || '_go', spec.tbl, 'go');

        EXECUTE format('ALTER TABLE static_gtfs.%I ADD PRIMARY KEY (%s)', spec.tbl, spec.pk_cols);
    END LOOP;

    -- Secondary indexes: rename the TTC copy, recreate on the parent under the
    -- original name; Postgres attaches the matching _ttc index rather than rebuilding.
    FOR idx IN
        SELECT * FROM (VALUES
            ('idx_routes_short_name', 'routes',     'USING btree (route_short_name)'),
            ('idx_stops_location',    'stops',      'USING gist (location)'),
            ('idx_stops_name_trgm',   'stops',      'USING gin (stop_name gin_trgm_ops)'),
            ('idx_trips_route',       'trips',      'USING btree (route_id)'),
            ('idx_trips_service',     'trips',      'USING btree (service_id)'),
            ('idx_stop_times_stop',   'stop_times', 'USING btree (stop_id)')
        ) AS t(name, tbl, def)
    LOOP
        EXECUTE format('ALTER INDEX static_gtfs.%I RENAME TO %I', idx.name, idx.name || '_ttc');
        EXECUTE format('CREATE INDEX %I ON static_gtfs.%I %s', idx.name, idx.tbl, idx.def);
    END LOOP;
END
$$;

COMMENT ON COLUMN static_gtfs.routes.feed_id IS
    'QuantumLane source key (= realtime.*.agency_id), e.g. ''ttc'', ''go''. Partition key. '
    'Distinct from agency_id, which is whatever the GTFS feed publishes.';

COMMENT ON INDEX static_gtfs.idx_routes_short_name IS
    'Supports lookups like "route 504" by the human-facing short name in API queries.';
COMMENT ON INDEX static_gtfs.idx_stops_location IS
    'Supports "stops within N meters of point" queries used by /v1/stops/nearby.';
COMMENT ON INDEX static_gtfs.idx_stops_name_trgm IS
    'Trigram index for fuzzy stop name search.';

INSERT INTO ops.schema_versions (version, description)
VALUES (7, 'static_gtfs multi-feed: feed_id column, LIST partitions per feed, FKs moved to loader');

COMMIT;
