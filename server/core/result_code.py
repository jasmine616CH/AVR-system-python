from enum import Enum


class ResultCode(Enum):
    """接口与后台操作的日志状态码，保持现有接口响应码兼容。"""

    SUCCESS = (200, "请求成功")
    PARAM_VALID_FAIL = (422, "参数校验失败")
    UNAUTHORIZED = (401, "服务身份认证失败")
    FORBIDDEN = (403, "无权限访问")
    NOT_FOUND = (404, "资源不存在")
    METHOD_NOT_ALLOWED = (405, "请求方法不允许")
    CONFLICT = (409, "数据冲突或当前状态不允许操作")
    UNSUPPORTED_MEDIA_TYPE = (415, "请求内容类型不支持")
    INTERNAL_ERROR = (500, "系统内部异常")
    SERVICE_UNAVAILABLE = (503, "服务暂时不可用")

    SERVICE_STARTED = (20001, "Python 后端启动成功")
    SERVICE_STOPPED = (20002, "Python 后端已停止")
    SERVICE_START_FAILED = (50001, "Python 后端启动失败")
    MQTT_DISABLED = (20030, "车辆 MQTT 接入未启用")
    MQTT_CONNECTED = (20031, "车辆 MQTT 订阅成功")
    TELEMETRY_SAVED = (20032, "车辆状态入库成功")
    MQTT_DISCONNECTED = (50330, "车辆 MQTT 连接断开")
    MQTT_REJECTED = (50331, "车辆 MQTT 连接被拒绝")
    MQTT_SUBSCRIBE_FAILED = (50332, "车辆 MQTT 订阅失败")
    TELEMETRY_REJECTED = (40030, "车辆状态报文格式不合法")
    TELEMETRY_DROPPED = (50333, "状态入库队列已满，丢弃 QoS0 报文")
    TELEMETRY_RETRY = (50334, "车辆状态入库失败，等待重试")
    CACHE_RETRY = (50335, "车辆状态缓存刷新失败，等待重试")

    def __init__(self, code: int, message: str):
        self.code = code
        self.message = message

    @classmethod
    def from_http_status(cls, status: int):
        for result in cls:
            if result.code == status:
                return result
        return cls.INTERNAL_ERROR if status >= 500 else cls.PARAM_VALID_FAIL if status >= 400 else cls.SUCCESS
