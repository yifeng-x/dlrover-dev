"""Stable dashboard error codes and their default Chinese messages."""

from enum import Enum


class AppErrorCode(Enum):
    SUCCESS = ("SUC0000", "成功")

    # 请求与访问控制
    NOT_FOUND = ("NOT_FOUND", "接口不存在")
    UNAUTHORIZED = ("UNAUTHORIZED", "身份验证失败")
    FORBIDDEN = ("FORBIDDEN", "没有访问权限")
    CONTENT_LENGTH_REQUIRED = ("CONTENT_LENGTH_REQUIRED", "请使用 Content-Length 指定请求体长度")
    INVALID_BODY_SIZE = ("INVALID_BODY_SIZE", "请求体为空或超过大小限制")
    INVALID_RECORD = ("INVALID_RECORD", "提交的数据无效")
    INTERNAL_ERROR = ("INTERNAL_ERROR", "服务器内部错误")

    # 看板与作业
    INVALID_FILTER = ("INVALID_FILTER", "筛选条件无效")
    FILTER_OPTIONS_UNAVAILABLE = ("FILTER_OPTIONS_UNAVAILABLE", "暂时无法获取筛选选项")
    INVALID_JOB_UID = ("INVALID_JOB_UID", "作业标识无效")
    JOB_NOT_FOUND = ("JOB_NOT_FOUND", "找不到该作业")
    DATA_UNAVAILABLE = ("DATA_UNAVAILABLE", "暂时无法读取看板数据")
    STORE_UNAVAILABLE = ("STORE_UNAVAILABLE", "存储服务暂不可用")

    # 基线与外部依赖
    INVALID_BASELINE = ("INVALID_BASELINE", "无效的基线设置")
    BASELINE_CHANGED = ("BASELINE_CHANGED", "数据已变化，请重新计算后保存")
    BASELINE_STORAGE_UNAVAILABLE = ("BASELINE_STORAGE_UNAVAILABLE", "基线存储服务暂不可用")
    LOW_CODE_TASKS_UNAVAILABLE = ("LOW_CODE_TASKS_UNAVAILABLE", "暂时无法获取低代码平台任务")
    GPU_UTILIZATION_UNAVAILABLE = ("GPU_UTILIZATION_UNAVAILABLE", "暂时无法获取 GPU 利用率")

    def __init__(self, code: str, msg: str):
        self._code = code
        self._msg = msg

    @property
    def code(self) -> str:
        return self._code

    @property
    def msg(self) -> str:
        return self._msg
