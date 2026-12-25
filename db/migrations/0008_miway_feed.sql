-- 0008_miway_feed.sql
-- MiWay (Mississauga) as the next feed, and stop-level status on trip updates.
--
-- 1. 'miway' partitions for every static_gtfs table (same pattern as 0007).
-- 2. realtime.trip_updates.stop_schedule_relationship: the GTFS-RT
--    StopTimeUpdate.ScheduleRelationship enum (0 scheduled, 1 SKIPPED, 2 no data).
--    Until now only the TRIP-level relationship was kept, so "this bus will not serve
--    this stop" was indistinguishable from a stop with no prediction. NULL = the feed
--    did not populate it, or the row predates this migration.
--
-- Both are metadata-only: a nullable column without a default rewrites nothing, and
-- the partitions start empty. ADD COLUMN needs a brief ACCESS EXCLUSIVE lock on
-- realtime.trip_updates; lock_timeout makes the migration fail cleanly (re-run it)
-- rather than queue behind a long export and block ingestion.
--
-- Apply BEFORE deploying the matching ingestion image: the new code writes the column.
-- The old code keeps working after the migration.

BEGIN;

SET LOCAL lock_timeout = '30s';

DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['agency', 'routes', 'stops', 'trips', 'stop_times',
                               'calendar', 'calendar_dates', 'shapes']
    LOOP
        EXECUTE format('CREATE TABLE static_gtfs.%I PARTITION OF static_gtfs.%I FOR VALUES IN (%L)',
                       tbl || '_miway', tbl, 'miway');
    END LOOP;
END
$$;

ALTER TABLE realtime.trip_updates ADD COLUMN stop_schedule_relationship SMALLINT;

COMMENT ON COLUMN realtime.trip_updates.stop_schedule_relationship IS
    'GTFS-RT StopTimeUpdate.ScheduleRelationship: 0 scheduled, 1 skipped, 2 no data. '
    'NULL when unset by the feed or written before migration 0008. '
    'schedule_relationship is the separate TRIP-level value.';

INSERT INTO ops.schema_versions (version, description)
VALUES (8, 'MiWay static partitions; stop-level schedule_relationship on trip_updates');

COMMIT;
