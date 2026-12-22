-- One-time, destructive migration. Stop writers and back up status history first.
-- Run in one transaction, for example with psql --single-transaction -v ON_ERROR_STOP=1.
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(174901, 20261204);
LOCK TABLE vehicle.vehicle_status_history IN ACCESS EXCLUSIVE MODE;

DO $reset$
DECLARE
    old_partition record;
    dropped_count integer := 0;
BEGIN
    FOR old_partition IN
        SELECT n.nspname, c.relname, c.relkind
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE i.inhparent = 'vehicle.vehicle_status_history'::regclass
    LOOP
        IF old_partition.nspname <> 'vehicle' OR old_partition.relkind <> 'r'
            OR old_partition.relname !~ '^vehicle_status_history_[0-9]{6}$' THEN
            RAISE EXCEPTION 'Expected a monthly history partition, found %.%',
                old_partition.nspname, old_partition.relname;
        END IF;
        EXECUTE format('DROP TABLE %I.%I', old_partition.nspname, old_partition.relname);
        dropped_count := dropped_count + 1;
    END LOOP;
    IF dropped_count = 0 THEN
        RAISE EXCEPTION 'No monthly history partitions to reset';
    END IF;
END $reset$;

ALTER TABLE vehicle.vehicle_status_history ALTER COLUMN status_record_id RESTART WITH 1;

-- Keep the existing SQL argument name for callers using named arguments.
CREATE OR REPLACE FUNCTION vehicle.ensure_status_partitions(
    p_reference_date date DEFAULT (clock_timestamp() AT TIME ZONE 'UTC')::date,
    p_months_ahead integer DEFAULT 30
) RETURNS integer
LANGUAGE plpgsql
SET search_path TO pg_catalog, public
SET TimeZone TO 'UTC'
SET DateStyle TO 'ISO, YMD'
AS $ensure$
DECLARE
    days_ahead ALIAS FOR $2;
    day_start date;
    partition_name text;
    expected_bound text;
    existing oid;
    actual_bound text;
    created_count integer := 0;
BEGIN
    IF p_reference_date IS NULL OR NOT isfinite(p_reference_date)
        OR days_ahead IS NULL OR days_ahead NOT BETWEEN 1 AND 366 THEN
        RAISE EXCEPTION 'Reference date must be finite and days ahead must be between 1 and 366';
    END IF;

    PERFORM pg_advisory_xact_lock(174901, 20261204);
    FOR day_offset IN 0..days_ahead LOOP
        day_start := p_reference_date + day_offset;
        partition_name := 'vehicle_status_history_' || to_char(day_start, 'YYYYMMDD');
        expected_bound := format('FOR VALUES FROM (%L) TO (%L)',
            day_start::timestamptz, (day_start + 1)::timestamptz);
        existing := to_regclass(format('vehicle.%I', partition_name));

        IF existing IS NULL THEN
            EXECUTE format('CREATE TABLE vehicle.%I PARTITION OF vehicle.vehicle_status_history %s',
                partition_name, expected_bound);
            EXECUTE format('COMMENT ON TABLE vehicle.%I IS %L', partition_name,
                '车辆状态记录 ' || to_char(day_start, 'YYYY-MM-DD') || ' UTC');
            created_count := created_count + 1;
        ELSE
            SELECT pg_get_expr(c.relpartbound, c.oid) INTO actual_bound
            FROM pg_class c
            JOIN pg_inherits i ON i.inhrelid = c.oid
            WHERE c.oid = existing AND i.inhparent = 'vehicle.vehicle_status_history'::regclass;
            IF actual_bound IS DISTINCT FROM expected_bound THEN
                RAISE EXCEPTION 'Existing object vehicle.% is not the expected daily partition', partition_name;
            END IF;
        END IF;
    END LOOP;
    RETURN created_count;
END $ensure$;

COMMENT ON FUNCTION vehicle.ensure_status_partitions(date, integer) IS
    '按 recorded_at 预建 UTC 日分区，第二个参数为预建天数（另含当天）';
SELECT vehicle.ensure_status_partitions();
