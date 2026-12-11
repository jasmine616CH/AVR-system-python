# AVR Python Capability Service

Internal FastAPI service called by the Java business backend. Java remains the owner of business data and browser-facing authorization.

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
小车 → MQTT broker → Python MQTT 接收队列 → 遥测 PostgreSQL / Redis
                                            ↑
前端 → Java（登录、菜单/区域权限、业务车辆绑定）→ 内部 HTTP 查询
```

Python 不提供原服务的静态页面、浏览器 CORS 或匿名 WebSocket。Java 使用 `X-Service-Key` 调用内部接口，并可传递 `X-Trace-Id`。Python 响应沿用 `{code: 0, message, data, trace_id}`，Java 将成功响应转换为自己的 `code: 200` 格式。

| 模块目录 | 职责 |
| --- | --- |
| `vehicle/controller/telemetry_controller.py` | 内部状态、历史、健康接口 |
| `vehicle/dto/telemetry_dto.py` | 车端 JSON 严格校验模型 |
| `vehicle/service/mqtt_ingestor.py` | MQTT 订阅、有界队列、提交后 ACK |
| `vehicle/service/telemetry_protocol.py` | topic 校验、事件去重键、在线/过期判定 |
| `vehicle/service/telemetry_runtime.py` | 连接、后台 outbox、启动和关闭 |
| `vehicle/service/telemetry_service.py` | 查询与异常转换 |
| `vehicle/mapper/telemetry_mapper.py` | PostgreSQL 原始历史/最新状态、Redis 缓存与 outbox |
| `vehicle/mapper/sql/001_init.sql` | 独立遥测库的幂等初始化 SQL，随 Python 包发布 |
| `vehicle/vo/telemetry_vo.py` | 返回给 Java 的数据模型 |

### 配置与启动

1. 安装更新后的依赖：`python -m pip install -e ".[dev]"`。
2. 在 `.env` 设置 `INTERNAL_SERVICE_KEY`；Java 的 `PYTHON_INTERNAL_SERVICE_KEY` 必须与其一致。
3. 创建独立 PostgreSQL 遥测数据库并填写 `DATABASE_URL`，例如 `postgresql://telemetry:密码@127.0.0.1:5432/avr_vehicle_telemetry`。该账号需有建表权限；首次启动会创建 `vehicle_events`、`vehicle_states`、`vehicle_cache_outbox` 及 revision sequence。禁止填写 Java 业务库地址。Redis 使用专用实例或逻辑库，通过 `REDIS_URL` 配置。
4. 配置 `MQTT_HOST/PORT/USERNAME/PASSWORD`，订阅账号需能读取 `vehicles/+/telemetry` 和 `vehicles/+/status`，无需发布权限。远程连接按实际网络设置 TLS 和证书。
5. 设置 `VEHICLE_MQTT_ENABLED=true`，使用单 worker 启动：`python -m uvicorn server.main:app --host 127.0.0.1 --port 8000 --workers 1`。

默认关闭 MQTT，基础健康服务仍可启动；关闭时车辆接口返回 503。启用后 PostgreSQL 启动失败会阻止应用就绪，Redis 缓存故障保留 PostgreSQL 查询回退；MQTT 订阅断开和 Redis 故障都会使 readiness 返回 503。每个运行实例须使用唯一 `MQTT_CLIENT_ID`；当前架构不支持通过增加 Uvicorn worker 扩展 MQTT 消费。

### 内部 API

所有下列接口均需要 `X-Service-Key`，状态查询返回 `Cache-Control: no-store`。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/v1/vehicle/telemetry` | 全部设备快照，data 为 `{type, ts, vehicles}`；仅面向可信 Java 服务 |
| `GET /api/v1/vehicle/telemetry/{vehicle_id}` | 单车状态，无数据返回 404 |
| `GET /api/v1/vehicle/telemetry/{vehicle_id}/history` | `start_ms`、`end_ms` 可选，采样毫秒时间双端包含；limit 默认 100，最大 1000，按入库 ID 倒序 |
| `GET /api/v1/vehicle/health` | PostgreSQL、Redis、MQTT 订阅、队列、拒收和 QoS0 丢弃计数 |

这里 `vehicle_id` 是 topic 中的设备 ID（1–64 位字母、数字、下划线或连字符），与 Java 数值型业务车辆 ID 分开。Java 在厂商 `vehicle_device.endpoint_config` 读取 `mqtt_vehicle_id`；缺省时使用已绑定的 `vehicle_sn`。Java 对外接口为 `/api/vehicles/{业务车辆ID}/telemetry` 及其 `/history`，对接说明位于 Java 项目的 `docs/vehicle-telemetry-api.md`。

### 协议与可靠性

车端继续发送 `vehicles/{vehicle_id}/telemetry` 和 `vehicles/{vehicle_id}/status`，JSON 不变：

```json
{"type":"telemetry","payload":{"ts":1793520000000,"online":true,"speed":8.2,"mileage":12.345,"position":{"lat":30.6586,"lng":104.0648,"heading":90.0}}}
```

`ts` 为 Unix 毫秒，speed 为 **km/h**，mileage 为 km，battery 为百分比，坐标为 WGS84；没有上报的值不补零。`online`、`bridge_connected`、`stale`、`position_stale` 分别表达有效在线状态、桥接状态、遥测过期、坐标过期。最新位置独立保留，迟到遥测不会覆盖更新状态；retained telemetry 拒收，retained connected=true 不能证明在线。

数据库提交后才 ACK QoS1，原始历史、最新状态和缓存 outbox 在同一事务落库；Redis 故障可恢复。上游 QoS0 在断网或队列溢出时仍可能丢失，服务端 QoS1 订阅不会提升上游可靠性。历史默认不自动清理，需由部署方设置备份与保留周期。原 MQTT 项目及其前端演示文件保留在原目录，不作为本服务运行依赖。

运行 `python -m pytest` 验证基础服务、协议、状态合并、存储事务、Redis Lua CAS、MQTT 和内部接口。数据库替身及 loopback MQTT 测试不能代替真实 PostgreSQL/Redis/broker 和实车验收。

## Service boundary

The service exposes internal capability APIs and owns a dedicated MQTT telemetry store. Java owns business data, browser authentication and region authorization. Python does not connect to the Java business database or expose browser-facing telemetry endpoints.
