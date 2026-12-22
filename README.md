# AVR Python Capability Service

Internal FastAPI service and MQTT ingestion worker for the AVR platform. Python writes MQTT telemetry only into the existing vehicle.vehicle_status_history table; Java manages business APIs and browser authorization.

## Local setup

```powershell
cd C:\Users\GSY\Desktop\AVR-system-python
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
Copy-Item .env.example .env
```

Set a private `INTERNAL_SERVICE_KEY` in `.env` before using protected routes. Keep `.env` out of source control. A development key can be generated with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Start the service:

```powershell
python -m uvicorn server.main:app --reload --host 127.0.0.1 --port 8000
```

OpenAPI UI is available at `http://127.0.0.1:8000/docs`. Liveness is `GET /health/live`; readiness is `GET /health/ready`; Java can probe `GET /api/v1/health` with the `X-Service-Key` header. All responses include a `trace_id`; send `X-Trace-Id` to correlate Java and Python logs.

Run tests with `python -m pytest`.

## 项目结构与接口

采用与 Java 项目 `module/system` 对应的组织方式：先按业务模块划分，再在模块内按职责分层。FastAPI 应用入口为 `server/main.py`，统一路由入口为 `server/router.py`。配置从环境变量或项目根目录的 `.env` 文件读取。

```text
server/
├── main.py                       # 创建应用，安装中间件，注册路由
├── router.py                     # 汇总各业务模块的路由
├── core/                         # 共享配置、鉴权、异常处理、请求追踪
├── schemas/
│   └── common.py                 # 通用响应 ApiResponse
└── module/
    └── system/
        ├── router.py             # 汇总本模块的 controller 路由
        ├── controller/
        │   └── health_controller.py
        ├── service/
        │   └── health_service.py
        ├── mapper/               # 数据访问层（预留）
        ├── dto/                  # 请求模型（预留）
        ├── entity/               # 数据库实体（预留）
        └── vo/
            └── health_vo.py      # 健康检查响应模型
```

| 分层 | 对应 Java 概念 | 职责 |
| --- | --- | --- |
| `controller` | `@RestController` | 定义 FastAPI 路由、接收和校验请求、注入 service、封装 HTTP 响应 |
| `service` | `Service` / `ServiceImpl` | 实现业务规则和业务编排，需要数据时调用 mapper |
| `mapper` | MyBatis Mapper | 封装数据库查询与写入，由 Python 数据访问库实现 |
| `dto` | 请求 DTO | 用 Pydantic 定义请求体及校验规则 |
| `entity` | 数据库 Entity | 定义持久化实体或 ORM 表映射 |
| `vo` | 响应 VO | 用 Pydantic 定义返回给调用方的数据 |

典型调用方向为 `controller → service → mapper`，mapper 负责读写 entity，controller 用 DTO 接收请求、用 VO 返回业务数据。共享配置和工具放在 `core`，通用响应放在 `schemas/common.py`，不放进某个业务模块。

当前健康检查已经拆为 controller、service 和 VO；它不需要数据库或请求体，因此 mapper、entity、dto 只保留带说明的包。Python 中直接用类实现 service，后续存在多种实现时再按需要抽象接口。

### 新增业务模块

以 `vehicle` 模块为例：

1. 在 `server/module/vehicle/` 下创建与 `system` 相同的分层包，把接口写到 `controller/vehicle_controller.py`，业务逻辑写到 `service/vehicle_service.py`。
2. 在 controller 中声明 `APIRouter`，通过 `Depends` 注入 service；内部接口可沿用 `Depends(require_service_key)`。
3. 在 `server/module/vehicle/router.py` 中汇总 controller 路由：

   ```python
   from fastapi import APIRouter
   from server.module.vehicle.controller.vehicle_controller import router as vehicle_controller_router

   api_router = APIRouter(prefix="/vehicle", tags=["vehicle"])
   api_router.include_router(vehicle_controller_router)
   ```

4. 在 `server/router.py` 中显式注册新模块：

   ```python
   from server.module.vehicle.router import api_router as vehicle_api_router

   api_router.include_router(vehicle_api_router)
   ```

所有业务模块统一挂载到配置的 `API_V1_PREFIX`（默认 `/api/v1`）下；例如 vehicle controller 定义的 `/status` 将成为 `/api/v1/vehicle/status`。公开健康探针通过 `public_router` 单独注册。

### 现有接口

| 地址 | 用途 |
| --- | --- |
| `GET /docs` | Swagger UI 交互式接口文档 |
| `GET /redoc` | ReDoc 接口文档 |
| `GET /openapi.json` | OpenAPI 接口定义 |
| `GET /health/live` | 服务存活检查，无需密钥 |
| `GET /health/ready` | 就绪检查，未设置内部密钥时返回 503 |
| `GET /api/v1/health` | 内部服务健康检查，需提供 `X-Service-Key` 请求头 |

在项目根目录运行上述启动命令后，打开 <http://127.0.0.1:8000/docs> 即可查看接口。健康检查、业务响应和错误响应使用 `code`、`message`、`data`、`trace_id` 统一结构；接口文档与 OpenAPI 定义使用框架默认格式。

## 小车 MQTT 模块与 Java 对接

现有 `vehicle_server_mqtt` 的连接、协议和遥测存储已迁入 `server/module/vehicle`。数据流为：

```text
小车 → MQTT broker → Python 接收、校验、车辆绑定映射
                              ↓
             同一 PostgreSQL 状态历史记录：业务车辆状态 + MQTT 原始消息与合并状态
                              ↓
             vehicle.vehicle_status_history ← Java 原有数据库查询

Python 内部 HTTP 状态/历史接口仍保留，用于查询原始 MQTT 数据和诊断。
```

Python 不提供原服务的静态页面、浏览器 CORS 或匿名 WebSocket。Java 使用 `X-Service-Key` 调用内部接口，并可传递 `X-Trace-Id`。Python 响应沿用 `{code: 0, message, data, trace_id}`，Java 将成功响应转换为自己的 `code: 200` 格式。

| 模块目录 | 职责 |
| --- | --- |
| `vehicle/controller/telemetry_controller.py` | 内部状态、历史、健康接口 |
| `vehicle/dto/telemetry_dto.py` | 车端 JSON 严格校验模型 |
| `vehicle/service/mqtt_ingestor.py` | MQTT 订阅、有界队列、提交后 ACK |
| `vehicle/service/telemetry_protocol.py` | topic 校验、事件去重键、在线/过期判定 |
| `vehicle/service/telemetry_runtime.py` | 连接、缓存重建、启动和关闭 |
| `vehicle/service/telemetry_service.py` | 查询与异常转换 |
| `vehicle/mapper/telemetry_mapper.py` | 既有状态历史表的原始消息/最新状态查询及 Redis 缓存 |
| `vehicle/mapper/business_status_mapper.py` | MQTT 设备到业务车辆的绑定解析、单位换算、直接写业务状态表 |
| `vehicle/mapper/sql/001_init.sql` | 启动时只校验既有业务表，应用不自动建表 |
| `vehicle/mapper/sql/003_consolidate_vehicle_history.sql` | 复用已注释状态历史表，补充可空原始消息字段并移除空的旧辅助表 |
| `vehicle/vo/telemetry_vo.py` | 返回给 Java 的数据模型 |

### 配置与启动

1. 安装更新后的依赖：`python -m pip install -e ".[dev]"`。
2. 在 `.env` 设置 `INTERNAL_SERVICE_KEY`；Java 的 `PYTHON_INTERNAL_SERVICE_KEY` 必须与其一致。
3. 将 `DATABASE_URL` 指向 **Java 正在使用的 PostgreSQL 业务库**，保留 `VEHICLE_BUSINESS_WRITE_ENABLED=true`。先由迁移账号执行 `server/module/vehicle/mapper/sql/003_consolidate_vehicle_history.sql`。数据库须已有 PostGIS、`vehicle.vehicel`、`vehicle.vehicle_device`、`vehicle.vehicle_status_history` 及当前月份分区。应用启动只校验，不创建表。Redis 使用专用实例或逻辑库，通过 `REDIS_URL` 配置。
4. 配置 `MQTT_HOST/PORT/USERNAME/PASSWORD`，订阅账号需能读取 `vehicles/+/telemetry` 和 `vehicles/+/status`，无需发布权限。远程连接按实际网络设置 TLS 和证书。
5. 设置 `VEHICLE_MQTT_ENABLED=true`，使用单 worker 启动：`python -m uvicorn server.main:app --host 127.0.0.1 --port 8000 --workers 1`。

默认关闭 MQTT，基础健康服务仍可启动；关闭时车辆接口返回 503。启用后 PostgreSQL 启动失败会阻止应用就绪，Redis 缓存故障保留 PostgreSQL 查询回退；MQTT 订阅断开和 Redis 故障都会使 readiness 返回 503。每个运行实例须使用唯一 `MQTT_CLIENT_ID`；当前架构不支持通过增加 Uvicorn worker 扩展 MQTT 消费。

为 Python 使用独立数据库账号，仅授予 `vehicle` schema 的 USAGE、车辆档案和连接配置的 SELECT、绑定行锁所需的 `vehicle.vehicle_device` UPDATE、`vehicle.vehicle_status_history` SELECT/INSERT 及其 identity 序列 USAGE；保留 PostGIS 所在 `public` 的 USAGE。运行账号不需要建表权限或表所有权。旧的独立原始库模式已取消，启用 MQTT 时不允许 `VEHICLE_BUSINESS_WRITE_ENABLED=false`。

以已加注释的四张业务表为准：`vehicel`、`vehicle_device`、`vehicle_command`、`vehicle_status_history`。原始消息与合并状态统一保存到状态历史表带中文注释的可空 `mqtt_data` 字段；Redis 只缓存。删除 `vehicle_events`、`vehicle_states`、`vehicle_cache_outbox`、`vehicle_business_outbox`，不再另建状态或 outbox 表。迁移拒绝删除有数据的辅助表，必须先导出/迁移，避免静默丢数据。完整说明见 [数据库调整文档](docs/vehicle-schema-migration.md)。

### 自动入库与字段对应

数据收到后立即尝试写库，不需要 Java 发起 HTTP 查询来触发。两端使用同一套映射规则：从 `vehicle.vehicle_device` 读取 MQTT 协议记录，`endpoint_config.mqtt_vehicle_id` 优先，缺省时使用 `vehicle_sn`；显式空值或非字符串不回退。只有唯一匹配且已绑定真实车辆档案时才写入业务表。

| MQTT 数据 | 业务库 `vehicle.vehicle_status_history` |
| --- | --- |
| topic 设备 ID | 根据厂商绑定解析为数值型 `vehicle_id` |
| 有效在线判定 | `online_status`，在线 1、离线 2；过期消息不会被当作当前在线 |
| 未提供运行状态 | `run_status=0`（未知），不根据速度推测 |
| `position.lng` / `position.lat` | `location`，WGS84 PostGIS `geography(Point,4326)`；经度在前 |
| `speed`（km/h） | 除以 3.6，四舍五入为 3 位小数后写 `speed_mps` |
| `battery` | 四舍五入为 2 位小数后写 `battery_pct` |
| 入库时刻 | 省略 `recorded_at`，仍由 PostgreSQL `clock_timestamp()` 生成 |
| `payload.ts`、里程、航向及完整消息 | 保存于 `vehicle.vehicle_status_history.mqtt_data.event`，保留完整原始信息 |

可选字段未上报就写 NULL，零值正常保存。每条消息只写一条状态历史：原始消息在 `mqtt_data.event`，按独立时间合并后的完整快照在 `mqtt_data.state`。源事件键用于事务内去重，同设备并发通过 PostgreSQL advisory lock 串行化。`status_record_id` 同时作为 Redis 缓存版本，不再使用辅助序列。

晚到、桥接 connected=true 等不应刷新业务当前状态的消息仍保留原始数据，但标记 `mqtt_data.business_status=false`。Java 的最新状态、轨迹查询排除这类行；非 MQTT 的既有记录 mqtt_data 为空，继续正常查询。速度超过业务列精度时保留原始值，业务数值留空并标记为非当前状态，不静默截断。

设备未绑定或绑定歧义时不写入错误车辆、不确认 MQTT QoS1；消费者放入有界待绑定重试队列，每秒重试，正常容量下不阻塞其他已绑定设备。队列达到上限时施加背压。`binding_pending` 显示内存待绑定条数。崩溃后的 QoS1 恢复依赖 broker 的持久会话与未确认消息；QoS0 不保证重放。不会把入站遥测写入 `vehicle_command`，该表只保存下发指令。

SQL 异常时事务回滚并重试，提交后才确认 QoS1。Redis 失败不回滚 SQL；定时刷新、重启及查询时均可从状态历史重建缓存。实时/原始历史 HTTP 格式保持兼容；历史时间过滤仍针对源 `payload.ts`。

### 内部 API

所有下列接口均需要 `X-Service-Key`，状态查询返回 `Cache-Control: no-store`。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/v1/vehicle/telemetry` | 全部设备快照，data 为 `{type, ts, vehicles}`；仅面向可信 Java 服务 |
| `GET /api/v1/vehicle/telemetry/{vehicle_id}` | 单车状态，无数据返回 404 |
| `GET /api/v1/vehicle/telemetry/{vehicle_id}/history` | `start_ms`、`end_ms` 可选，采样毫秒时间双端包含；limit 默认 100，最大 1000，按入库 ID 倒序 |
| `GET /api/v1/vehicle/health` | PostgreSQL、Redis、MQTT 订阅、队列、拒收、QoS0 丢弃计数、待绑定数量 |

这里 `vehicle_id` 是 topic 中的设备 ID（1–64 位字母、数字、下划线或连字符），与 Java 数值型业务车辆 ID 分开。Java 在厂商 `vehicle_device.endpoint_config` 读取 `mqtt_vehicle_id`；缺省时使用已绑定的 `vehicle_sn`。Java 对外接口为 `/api/vehicles/{业务车辆ID}/telemetry` 及其 `/history`，对接说明位于 Java 项目的 `docs/vehicle-telemetry-api.md`。

### 协议与可靠性

车端继续发送 `vehicles/{vehicle_id}/telemetry` 和 `vehicles/{vehicle_id}/status`，JSON 不变：

```json
{"type":"telemetry","payload":{"ts":1793520000000,"online":true,"speed":8.2,"mileage":12.345,"position":{"lat":30.6586,"lng":104.0648,"heading":90.0}}}
```

`ts` 为 Unix 毫秒，speed 为 **km/h**，mileage 为 km，battery 为百分比，坐标为 WGS84；没有上报的值不补零。`online`、`bridge_connected`、`stale`、`position_stale` 分别表达有效在线状态、桥接状态、遥测过期、坐标过期。最新位置独立保留，迟到遥测不会覆盖更新状态；retained telemetry 拒收，retained connected=true 不能证明在线。

数据库提交后才 ACK QoS1；原始消息、合并状态与业务字段保存在同一条状态历史，Redis 故障可从历史表恢复。上游 QoS0 在断网或队列溢出时仍可能丢失，服务端 QoS1 订阅不会提升上游可靠性。历史默认不自动清理，需由部署方设置备份与保留周期。原 MQTT 项目及其前端演示文件保留在原目录，不作为本服务运行依赖。

运行 `python -m pytest` 验证基础服务、协议、状态合并、存储事务、Redis Lua CAS、MQTT 和内部接口。数据库替身及 loopback MQTT 测试不能代替真实 PostgreSQL/Redis/broker 和实车验收。

真实 PostgreSQL/PostGIS 测试：将 `AVR_BUSINESS_TEST_DATABASE_URL` 指向专门的测试集群（账号须有 CREATEDB、安装 PostGIS 的权限），运行 `python -m pytest tests/test_business_postgres.py`。同时验证 schema 迁移时，运行 `python -m pytest tests/test_business_postgres.py tests/test_vehicle_schema.py`；其中权限用例还需 CREATEROLE 或超级用户权限，测试会创建并清理临时受限账号。每项测试创建唯一临时数据库并在结束后删除该库，不修改指定连接中的已有表。普通 `pytest` 未设置变量时跳过这些测试。本地 `.env` 启用了 MQTT 时，基础单元测试进程应设置 `VEHICLE_MQTT_ENABLED=false`，专门的 MQTT 用例会自行启用所需配置。

## 单圈实际运行路线 CSV

服务支持按小车上报的任务执行 ID 和当前圈数保存运行路线，每圈一个 CSV，原有数据库状态和原始遥测继续按原流程保存。默认启用 `ROUTE_CSV_ENABLED=true`。没有任务/圈数的旧消息仍正常入库，不生成路线 CSV。文件默认位于项目 `data/route_csv`（可通过 `ROUTE_CSV_DIRECTORY` 修改），不纳入 Git。

车端沿用原 telemetry topic，在 `payload` 中增加成对字段：

```json
{
  "type": "telemetry",
  "payload": {
    "ts": 1793520000000,
    "online": true,
    "task_id": "run-20261218-001",
    "lap": 1,
    "position": {"lat": 30.6586, "lng": 104.0648, "heading": 90.0},
    "speed": 8.2
  }
}
```

`task_id` 支持非负整数或 1–64 位字母、数字、下划线、连字符；`lap` 支持从 0 或 1 开始的整数，也接受字段名 `current_lap`。同次执行中保持任务 ID 不变并单调增加圈数。重复执行同一计划时，请使用新的任务执行 ID，避免与上次的同一圈混淆。示例时间戳仅说明格式，实际发送必须使用车辆当前采样毫秒时间。

- 收到第一条带任务/圈数的消息开始记录；只把该消息中实际提供且 online=true 的坐标加入路线，不复用上一条坐标。
- 从第 1 圈变成第 2 圈时，封存第 1 圈；第 2 圈的消息只属于新圈。没有坐标的心跳也可以触发换圈。
- 文件按采样时间排序并按消息去重。已封存圈的迟到消息不会更改文件，仍按现有流程入库。
- 最后一圈没有后续圈数变化时，需要任务完成流程调用下面的完成接口。停车、离线和关闭服务不自动认定一圈结束；未结束就换任务的圈标为 interrupted，不生成完整圈 CSV。
- 活动圈数据保存在本地 `recordings.sqlite3` 恢复日志，重启继续同一圈。完成时生成 UTF-8 BOM CSV，临时文件写完并同步后原子替换；请持久化并备份整个路线目录。该日志不会创建或修改业务库中的表。

CSV 包含 `vehicle_id,task_id,lap,sample_ts_ms,received_at_ms,longitude,latitude,heading_deg,speed_kmh,mileage_km,battery_pct`，经纬度为 WGS84，速度 km/h，缺失可选值留空。文件名为服务端生成的记录 ID，列表返回其所属车辆、任务、圈数和点数。

以下为仅供 Java/受信任调用方访问的内部接口，均需 `X-Service-Key`；此处车辆 ID 是 MQTT 设备 ID，例如 `vehicle_001`。Java 对外暴露接口时仍须执行既有车辆/区域权限校验。

| 接口 | 用途 |
| --- | --- |
| `GET /api/v1/vehicle/routes/{vehicle_id}` | 最近 100 条圈记录，含活动圈与状态 |
| `POST /api/v1/vehicle/routes/{vehicle_id}/complete` | 结束最后一圈，JSON 为 `{"task_id":"run-20261218-001","lap":1}`；可重复调用 |
| `GET /api/v1/vehicle/routes/{vehicle_id}/{recording_id}/csv` | 下载已完成圈的 CSV；recording_id 来自列表/完成响应 |

例如在 PowerShell 手工封存最后一圈（密钥替换为本地实际值）：

```powershell
$headers = @{ "X-Service-Key" = "你的内部密钥" }
$body = @{ task_id = "run-20261218-001"; lap = 1 } | ConvertTo-Json
$result = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/api/v1/vehicle/routes/vehicle_001/complete" -Headers $headers -ContentType "application/json" -Body $body
$recordingId = $result.data.recording_id
Invoke-WebRequest -Uri "http://127.0.0.1:8000/api/v1/vehicle/routes/vehicle_001/$recordingId/csv" -Headers $headers -OutFile "本圈路线.csv"
```

没有记录返回 404；记录未完成、中断或没有有效坐标时返回 409；路线存储不可用返回 503。单 worker 运行，同一文件目录不能被多个服务实例同时采集。数据库提交后才记录路线恢复日志，两者均完成后确认 QoS1；导出文件被占用等错误由独立任务每秒重试，不影响其他车辆记录。恢复日志本身无法写入时暂缓确认并重试，不回滚已提交的业务历史。QoS0 断网/崩溃/溢出仍可能丢点，开始接收之前或晚于封存到达的坐标不会被补成完整路线。

详细边界与恢复设计见 [单圈路线说明](docs/lap-route-csv.md)。

## Service boundary

Python directly persists validated vehicle data into the shared business PostgreSQL database, including the existing vehicle status table. Java owns vehicle registration, business APIs, browser authentication and region authorization. Python retains internal telemetry APIs for raw data queries and diagnostics.
