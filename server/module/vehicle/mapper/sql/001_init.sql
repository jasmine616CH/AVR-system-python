-- Startup validation only. The application never creates telemetry tables.
-- Run 003_consolidate_vehicle_history.sql with the migration account first.
SELECT d.vehicle_id,d.vehicle_sn,d.protocol,d.endpoint_config,v.vehicel_id
FROM vehicle.vehicle_device d JOIN vehicle.vehicel v ON v.vehicel_id=d.vehicle_id LIMIT 0;
SELECT status_record_id,vehicle_id,online_status,run_status,location,
       speed_mps,battery_pct,recorded_at,mqtt_data
FROM vehicle.vehicle_status_history LIMIT 0;
