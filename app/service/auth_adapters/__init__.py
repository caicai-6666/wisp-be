"""可插拔认证适配器统一导出。"""

from .base import AuthLoginResult, AuthProviderAdapter, AuthProviderPublicInfo
from .dingtalk_h5 import DingTalkH5AuthAdapter
from .feishu_h5 import FeishuH5AuthAdapter
from .registry import AuthProviderRegistry
from .web_pin import WebPinAuthAdapter

__all__ = [
    "AuthLoginResult",
    "AuthProviderAdapter",
    "AuthProviderPublicInfo",
    "AuthProviderRegistry",
    "DingTalkH5AuthAdapter",
    "FeishuH5AuthAdapter",
    "WebPinAuthAdapter",
]
