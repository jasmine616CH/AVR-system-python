-- Run in one transaction, for example with psql --single-transaction -v ON_ERROR_STOP=1.
SET LOCAL lock_timeout = '5s';

ALTER TABLE vehicle.vehicle_status_history
    ADD COLUMN task_id bigint NOT NULL DEFAULT 0,
    ADD COLUMN video_channel_id bigint;

COMMENT ON COLUMN vehicle.vehicle_status_history.task_id IS '巡逻任务 ID，0 为任务模块上线前的占位值';
COMMENT ON COLUMN vehicle.vehicle_status_history.video_channel_id IS '状态入库时关联的已启用相机通道 ID，无关联时为空';

CREATE FUNCTION vehicle.set_status_video_channel() RETURNS trigger
LANGUAGE plpgsql
SET search_path TO pg_catalog
AS $function$
BEGIN
    SELECT channel.video_channel_id INTO NEW.video_channel_id
    FROM video.video_channel AS channel
    WHERE channel.vehicle_id = NEW.vehicle_id AND channel.enabled = 1
    ORDER BY channel.video_channel_id
    LIMIT 1;
    RETURN NEW;
END;
$function$;

CREATE TRIGGER set_status_video_channel
    BEFORE INSERT ON vehicle.vehicle_status_history
    FOR EACH ROW EXECUTE FUNCTION vehicle.set_status_video_channel();
