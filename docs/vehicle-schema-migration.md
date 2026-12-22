# 以已注释业务表为基准合并车辆遥测

日期：2026-12-13。本调整取代此前将四张辅助表迁入 vehicle 的方案。

## 状态历史日分区迁移

月分区升级到日分区时使用 `server/module/vehicle/mapper/sql/004_reset_vehicle_history_daily_partitions.sql`。这是一次性清空迁移，会删除原月分区及其中的状态、遥测和轨迹数据，并将 `status_record_id` 的下一个值重置为 1。

1. 暂停 Java 状态写入及分区维护、Python 采集，并备份状态历史主表、所有月分区、ID 序列和原分区维护函数。
2. 在确认业务库后，由迁移账号使用 `psql --single-transaction -v ON_ERROR_STOP=1 -f <004 脚本路径>` 执行迁移。UTC 当天及未来 30 天的分区会立即建立。
3. 在恢复服务前，只清理 Redis 的 `vehicle:status:latest` 键，释放旧 ID 对应的缓存版本。部署新版 Java，由它在启动时和每日定时维护日分区。预建天数由 `DB_PARTITIONS_DAYS_AHEAD` 配置，默认 30。

## 状态记录的任务和相机

部署新版 Java 前，执行 `server/module/vehicle/mapper/sql/005_vehicle_status_task_and_camera.sql`。`task_id` 以 0 作为任务模块上线前的占位值。写入状态时，触发器从 `video.video_channel` 查找该车辆启用的相机，保存最小的通道 ID。无可用绑定时 `video_channel_id` 为空。已有状态的相机 ID 保持为空，无法从当前绑定确定过去的关联。

使用受限账号写状态时，需授予 `video` schema 的 `USAGE`，以及 `video.video_channel` 中 `vehicle_id`、`video_channel_id`、`enabled` 三列的 `SELECT`。

## 最终表结构

保留用户已加中文注释的四张业务表及原有字段、约束。状态历史的分区粒度以已执行的迁移为准。

| 表 | 职责 |
| --- | --- |
| `vehicle.vehicel` | 车辆基础信息 |
| `vehicle.vehicle_device` | 车辆连接配置与绑定 |
| `vehicle.vehicle_command` | 车端下发指令发件箱 |
| `vehicle.vehicle_status_history` | 车辆状态、原始遥测及最新状态来源 |

删除 `vehicle_events`、`vehicle_states`、`vehicle_cache_outbox`、`vehicle_business_outbox` 和独立版本序列。采集后端不再创建这些对象。入站遥测不能合并到车端下发指令表，两者方向不同。

状态历史表仅补充一个可空 JSONB 字段 `mqtt_data`，带中文注释：`event` 保存完整源事件、设备 ID、采样和接收时间、去重键、里程及航向等原始数据；`state` 保存按各独立时间合并后的快照；`business_status=false` 标记晚到或桥接连接等不应更新业务当前状态的消息。非 MQTT 记录保持 NULL，原有写入不受影响。

业务列仍使用原有数值、单位和数据库生成的 recorded_at。每个 MQTT 事件仅落一条历史，状态记录 ID 作为缓存版本。Java 最新状态和轨迹 SQL 排除 business_status=false 的行，原始历史 API 仍返回所有遥测，按源 ts 过滤。状态表的分区是实际存储结构，不属于要删除的重复业务表。

## 迁移操作

1. 停止所有旧版采集进程，备份数据库并验证备份目录。
2. 确认连接正确业务库，由表所有者/迁移账号执行 `server/module/vehicle/mapper/sql/003_consolidate_vehicle_history.sql`。推荐 psql 启用 ON_ERROR_STOP。
3. 脚本在事务内锁定旧辅助表，检查为空后才补充字段/索引、删除辅助表和辅助序列。任何非空表、意外外部依赖、锁超时都会阻止提交。脚本不使用 CASCADE，不自动删除有数据的表；非空部署必须先导出并完成数据迁移，保留未绑定设备来源信息。
4. 部署并重启新 Java/Python。001_init.sql 仅做 schema 校验，不执行 DDL。缺少 mqtt_data 时启动失败，提示数据库列不存在，应先执行003。
5. 验证四张顶层业务表、原有对象 OID/行数/注释/分区、原始消息与状态 API、Java 轨迹，以及 Redis 故障后的重建。脚本可重复执行，不移动 PostGIS。

`public.spatial_ref_sys`、geometry_columns、geography_columns、空间类型和函数仍属于 PostGIS，保留原位。

## 权限与运行

运行账号只需 vehicle schema 的 USAGE、车辆档案/连接配置的 SELECT、连接配置行锁需要的 UPDATE、状态历史 SELECT/INSERT 及其 identity 序列 USAGE，以及 public 中 PostGIS 的访问权限。不需要建表权限、表所有权或任何辅助表权限。

Redis 为缓存，可从状态历史中的最新快照重建；无需数据库 outbox。未绑定/歧义设备暂不确认 QoS1，进入有界内存待绑定队列；绑定修复后重试，队列满时背压。进程崩溃后的 QoS1 重投依赖 broker 持久会话；QoS0 不保证恢复。健康检查 `binding_pending` 是内存待绑定数量。

旧 `VEHICLE_BUSINESS_WRITE_ENABLED=false` 独立原始库模式已取消。启用 MQTT 必须连接共享车辆业务库。

## 回退与验证

提交前失败，执行 ROLLBACK，原对象与数据不变。提交后回退须先停止新旧采集、备份并导出新增状态历史中的原始消息，再按备份恢复旧空辅助表及相匹配的旧后端；不要直接覆盖整个业务库而丢失迁移后的新业务数据，也不要删除 vehicle schema。

真实测试用 AVR_BUSINESS_TEST_DATABASE_URL 指向专用测试集群，需要 CREATEDB 和安装 PostGIS 权限；受限运行账号测试另需 CREATEROLE 或超级用户。每项测试创建独立数据库并清理，临时账号也会清理。测试管理权限不能授予采集运行账号。

测试覆盖合并后无辅助表、新消息单次落库、重复与并发去重、晚到消息、实际 Java 查询、Redis 故障/重启、事务回滚、空表清理和非空保护、受限账号以及 MQTT 确认/绑定重试。
