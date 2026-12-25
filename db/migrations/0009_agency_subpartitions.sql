-- 0009_agency_subpartitions.sql
-- Split each realtime day by agency, so agencies can have different hot retention.
--
-- Before: one table per day holds every agency's rows. Dropping one agency's day would
-- mean DELETE, which frees no disk: a past day gets no new inserts to reuse the space.
-- After:  each day is itself LIST-partitioned on agency_id:
--             trip_updates_p20260531            the day (drop it: every agency goes)
--               trip_updates_p20260531_ttc
--               trip_updates_p20260531_miway    drop it alone once it is archived
--               trip_updates_p20260531_other    DEFAULT: an agency nobody listed still lands
--
-- Days that already hold rows stay as they are (no data is moved) and leave through the
-- normal 3-day retention. Empty days, i.e. the pre-created forward ones, are rebuilt in
-- the new shape. So early trimming starts with the first day created in the new shape.
--
-- ops.ensure_realtime_day() is now the ONLY definition of what a day looks like. Both
-- `make up` (through ops.ensure_today_partition) and daily_partition_maintenance call it.
-- Adding an agency = a migration that replaces it with one more name in the list.
--
-- ops.cold_exports is the archive ledger. A row means: this agency-day was uploaded AND
-- read back from S3 with the expected size. Early trimming requires it.

BEGIN;

SET LOCAL lock_timeout = '30s';

-- Take both parents up front, as readers and writers do (parent, then child). Locking a
-- child first and its parent later, at DROP, deadlocks with live inserts and exports.
-- Same table order as the Parquet export.
LOCK TABLE realtime.trip_updates, realtime.vehicle_positions IN ACCESS EXCLUSIVE MODE;

CREATE FUNCTION ops.ensure_realtime_day(base TEXT, day DATE) RETURNS BOOLEAN
LANGUAGE plpgsql
AS $$
DECLARE
    part   TEXT := format('%s_p%s', base, to_char(day, 'YYYYMMDD'));
    agency TEXT;
BEGIN
    IF to_regclass(format('realtime.%I', part)) IS NOT NULL THEN
        RETURN FALSE;
    END IF;
    -- Explicit +00: day boundaries are UTC whatever the session time zone is.
    EXECUTE format(
        'CREATE TABLE realtime.%I PARTITION OF realtime.%I
         FOR VALUES FROM (%L) TO (%L) PARTITION BY LIST (agency_id)',
        part, base, day || ' 00:00:00+00', (day + 1) || ' 00:00:00+00');
    FOREACH agency IN ARRAY ARRAY['ttc', 'miway'] LOOP
        EXECUTE format('CREATE TABLE realtime.%I PARTITION OF realtime.%I FOR VALUES IN (%L)',
                       part || '_' || agency, part, agency);
    END LOOP;
    EXECUTE format('CREATE TABLE realtime.%I PARTITION OF realtime.%I DEFAULT',
                   part || '_other', part);
    RETURN TRUE;
END;
$$;

COMMENT ON FUNCTION ops.ensure_realtime_day(TEXT, DATE) IS
    'Creates one UTC day of realtime.<base>, sub-partitioned by agency. Idempotent: '
    'returns FALSE if the day already exists.';

CREATE OR REPLACE PROCEDURE ops.ensure_today_partition()
LANGUAGE plpgsql
AS $$
DECLARE
    today DATE := (NOW() AT TIME ZONE 'UTC')::date;
BEGIN
    PERFORM ops.ensure_realtime_day('vehicle_positions', today);
    PERFORM ops.ensure_realtime_day('trip_updates', today);
    RAISE NOTICE 'ops.ensure_today_partition: ensured partitions for %', today;
END;
$$;

-- Rebuild empty days from today on. The parents are locked, so no row can arrive between
-- the emptiness check and the drop.
DO $$
DECLARE
    base TEXT;
    part TEXT;
    day  DATE;
    used BOOLEAN;
BEGIN
    FOREACH base IN ARRAY ARRAY['vehicle_positions', 'trip_updates'] LOOP
        FOR part IN
            SELECT c.relname FROM pg_class c
            WHERE c.relnamespace = 'realtime'::regnamespace AND c.relkind = 'r'
              AND c.relispartition AND c.relname ~ ('^' || base || '_p[0-9]{8}$')
            ORDER BY 1
        LOOP
            day := to_date(right(part, 8), 'YYYYMMDD');
            CONTINUE WHEN day < (NOW() AT TIME ZONE 'UTC')::date;
            EXECUTE format('SELECT EXISTS (SELECT 1 FROM realtime.%I)', part) INTO used;
            CONTINUE WHEN used;
            EXECUTE format('DROP TABLE realtime.%I', part);
            PERFORM ops.ensure_realtime_day(base, day);
        END LOOP;
    END LOOP;
END
$$;

CREATE TABLE ops.cold_exports (
    table_name   TEXT NOT NULL,          -- 'trip_updates' | 'vehicle_positions'
    agency_id    TEXT NOT NULL,
    day          DATE NOT NULL,          -- UTC day
    s3_key       TEXT NOT NULL,
    row_count    BIGINT NOT NULL,
    byte_size    BIGINT NOT NULL,
    verified_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (table_name, agency_id, day)
);

COMMENT ON TABLE ops.cold_exports IS
    'Verified cold-tier archives, one row per table, agency and UTC day. '
    'daily_partition_maintenance drops an agency-day early only if its row count matches.';

INSERT INTO ops.schema_versions (version, description)
VALUES (9, 'Realtime days sub-partitioned by agency; cold-tier export ledger');

COMMIT;
