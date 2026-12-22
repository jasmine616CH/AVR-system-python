-- Retain the four commented business tables. Stop ingest and back up first.
-- Refuse nonempty auxiliary tables; export/migrate their data before retrying.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(hashtext('vehicle_mqtt_server.schema.v1'));
DO $check$
DECLARE schema_name text; table_name text; has_rows boolean;
BEGIN
    IF to_regclass('vehicle.vehicle_status_history') IS NULL THEN
        RAISE EXCEPTION 'The commented vehicle.vehicle_status_history business table must exist first';
    END IF;
    FOREACH schema_name IN ARRAY ARRAY['public','vehicle'] LOOP
        FOREACH table_name IN ARRAY ARRAY[
            'vehicle_business_outbox','vehicle_cache_outbox','vehicle_states','vehicle_events'
        ] LOOP
            IF to_regclass(format('%I.%I',schema_name,table_name)) IS NOT NULL THEN
                EXECUTE format('LOCK TABLE %I.%I IN ACCESS EXCLUSIVE MODE',schema_name,table_name);
                EXECUTE format('SELECT EXISTS(SELECT 1 FROM %I.%I)',schema_name,table_name) INTO has_rows;
                IF has_rows THEN
                    RAISE EXCEPTION 'Cannot remove nonempty %.%; export/migrate its data first',schema_name,table_name;
                END IF;
            END IF;
        END LOOP;
    END LOOP;
END
$check$;
ALTER TABLE vehicle.vehicle_status_history ADD COLUMN IF NOT EXISTS mqtt_data jsonb;
COMMENT ON COLUMN vehicle.vehicle_status_history.mqtt_data IS
    'MQTT原始消息与状态快照 event原始消息 state合并状态 business_status是否更新业务状态；非MQTT记录可空';
CREATE INDEX IF NOT EXISTS idx_vehicle_status_mqtt_latest
    ON vehicle.vehicle_status_history ((mqtt_data #>> '{event,vehicle_id}'),status_record_id DESC)
    WHERE mqtt_data IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_vehicle_status_mqtt_event_key
    ON vehicle.vehicle_status_history ((mqtt_data #>> '{event,event_key}'))
    WHERE mqtt_data IS NOT NULL;
-- No CASCADE: unexpected dependencies abort the transaction for review.
DROP TABLE IF EXISTS vehicle.vehicle_business_outbox, vehicle.vehicle_cache_outbox;
DROP TABLE IF EXISTS vehicle.vehicle_states, vehicle.vehicle_events;
DROP SEQUENCE IF EXISTS vehicle.vehicle_state_revision_seq;
DROP TABLE IF EXISTS public.vehicle_business_outbox, public.vehicle_cache_outbox;
DROP TABLE IF EXISTS public.vehicle_states, public.vehicle_events;
DROP SEQUENCE IF EXISTS public.vehicle_state_revision_seq;
COMMIT;
