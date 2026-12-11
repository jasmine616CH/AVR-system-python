# Vehicle MQTT Integration Implementation Plan

> 执行方式：当前会话逐项执行，保留两端已有修改，不提交或移动用户工作区。

**Goal:** 将车辆 MQTT 连接模块迁入 Python 并接入 Java 的认证车辆查询流程。

**Architecture:** 独立遥测存储和 MQTT 消费运行于 Python lifespan；内部 HTTP 查询由 Java client 调用，业务车辆 ID 在 Java 经区域校验后映射为 MQTT ID。

**Tech Stack:** FastAPI、Pydantic Settings、paho-mqtt、asyncpg、Redis、Spring Boot 4、JDK HttpClient、JUnit。

**Spec:** `docs/superpowers/specs/2026-12-11-vehicle-mqtt-integration-design.md`

## Global Constraints

- 车端 topic、JSON、速度 km/h、采样 Unix 毫秒保持兼容。
- Python 成功 code=0，Java 对外成功 code=200。
- Python 仅内部 X-Service-Key 接口，不迁入页面或匿名 WebSocket。
- Java 每次先做菜单/区域权限校验，设备配置仅服务端读取。
- 不覆盖现有 Python staged/unstaged 修改，不连接或修改真实业务数据库。

## Tasks

- [x] 补齐已缺失的 system/controller、service、vo 和 router，运行现有健康、安全、trace 测试。
- [x] 先迁入协议、存储和 MQTT 测试，再迁入 dto/telemetry_dto.py、mapper/telemetry_mapper.py、mapper/sql/001_init.sql、service/mqtt_ingestor.py 与 service/telemetry_protocol.py，调整导入和 SQL 资源路径。执行迁入测试。
- [x] 增加内部 HTTP/生命周期测试；实现 vehicle/router.py、controller/telemetry_controller.py、service/telemetry_service.py、service/telemetry_runtime.py、vo/telemetry_vo.py；扩充 Settings 和 main lifespan。测试禁用、启动关闭、错误响应、非法 ID/时间和内部鉴权。
- [x] 增加 Java HTTP client 与 service 的失败测试；实现 config/PythonVehicleProperties.java、client/PythonVehicleClient.java、client/PythonVehicleApiClient.java、service/VehicleTelemetryService.java、controller/VehicleTelemetryController.java、vo/VehicleTelemetryViews.java。使用现有 mapper/access 校验绑定与区域权限。
- [x] 更新 pyproject、.env.example、README、Java application.yml 与 docs/vehicle-telemetry-api.md，说明依赖部署和两端密钥、MQTT ID 映射、接口响应与单位。
- [x] 执行全部 Python 测试、Java 测试和打包，审阅 diff；记录真实服务/实车验收限制。

## 验证结果（2026-12-11）

- Python：`python -m pytest -q`，195 passed，无跳过；包含真实 Paho loopback MQTT ACK 测试和 fakeredis Lua CAS 测试。
- Python：`python -m pip wheel . --no-deps --wheel-dir dist` 成功；检查 wheel 包内包含 `server/module/vehicle/mapper/sql/001_init.sql`。
- Java：使用本机 JDK 25 / Maven 3.9.12 执行 `verify` 成功，11 tests，0 failures，0 errors，0 skipped；已生成可运行 jar。
- 跨语言：启动 Python 的合成遥测 FastAPI fixture，Java 真实 HTTP 查询状态/历史测试通过；测试服务器已关闭。
- 新增 Java 文件按仓库 Eclipse 规则格式化并校验；两项目 `git diff --check` 通过。
- 独立只读审查未发现阻断问题。未连接真实 broker、PostgreSQL、Redis 或实车；启用前需填写部署凭据并执行实际链路验收。
