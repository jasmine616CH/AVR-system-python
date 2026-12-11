# 小车 MQTT 能力迁移与 Java 对接

按用户要求将 `vehicle_server_mqtt` 的连接能力迁入本项目，Python 面向 Java 提供内部 API，Java 负责用户认证、车辆档案映射和区域权限。

## 数据流与边界

车辆 → MQTT → Python 有界队列 → 独立 PostgreSQL 遥测库/Redis → Python 内部 HTTP API → Java vehicle 模块。

采用 Java 拉取 HTTP 的方式，沿用源服务已有查询能力，不增加推送中间件或回调认证入口。保留车端 topic、JSON、QoS、校验、时间排序、去重、outbox 与缓存恢复语义。Python 不连接 Java 业务库，不迁移静态页面、CORS 或匿名 WebSocket。

## Python 模块

`server/module/vehicle` 下按 controller、service、mapper、dto、vo 组织。mapper 保留原 PostgreSQL/Redis 存储；service 管理 MQTT 生命周期与查询；dto 放协议模型；vo 定义状态、快照、历史及健康返回模型。SQL 放 mapper/sql 并作为包资源发布。

内部接口使用已有 `X-Service-Key`、统一响应和 trace_id：

- `GET /api/v1/vehicle/telemetry`：全部快照。
- `GET /api/v1/vehicle/telemetry/{vehicle_id}`：单车快照，未知设备返回 404。
- `GET /api/v1/vehicle/telemetry/{vehicle_id}/history`：采样毫秒时间范围（双端包含），最多 1000 条。
- `GET /api/v1/vehicle/health`：存储、MQTT、队列与丢弃计数。

`VEHICLE_MQTT_ENABLED` 默认 false；启用时要求配置独立遥测库、Redis、MQTT 和内部密钥。应用 lifespan 启停连接、后台消费者和 outbox。公开 readiness 纳入启用模块的依赖检查。

## Java 模块

在 `module/vehicle` 增加 Python HTTP client、配置、遥测 service、controller 和 VO。服务端读取已绑定的 `vehicle_device`，通过 `endpoint_config.mqtt_vehicle_id` 确定 topic 设备 ID；字段缺省时使用 `vehicle_sn`。协议须为 MQTT，设备 ID 限制为 `[A-Za-z0-9_-]{1,64}`。浏览器只能提交业务车辆 ID，不能自行指定 topic ID 或 Python 地址。

Java 提供 `/api/vehicles/{id}/telemetry` 和 `/api/vehicles/{id}/telemetry/history`。每次操作先验证现有菜单/区域权限，再调用 Python。保留原有 `latest-status`、`trajectory` 数据库契约，实时 MQTT 数据使用独立接口，速度单位明确为 km/h。Python 内部成功码为 0，Java 对外成功码沿用 200。上游超时映射 504、服务未配置/不可用映射 503、协议错误映射 502、未知遥测映射 404；密钥与上游原始错误不回传。

## 验证

先运行现有测试记录基线；补齐当前缺失的 system 健康模块。迁移源协议、存储、MQTT 测试并调整导入；增加内部鉴权、禁用模块、生命周期、查询边界、Java HTTP 契约及区域隔离测试。用本机可用 JDK 25 编译和运行 Java 测试。真实 broker、PostgreSQL、Redis 验收单独记录，不将替身测试描述为实车联调。
