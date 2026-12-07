from dataclasses import field, dataclass
from typing import Union

import numpy as np
from pydantic import Field

from Models.base.custom_pydantic import CustomBaseModel


@dataclass
class CaptchaInfo:
    img: np.ndarray
    position: list[int, int, int, int]  # x1,y1,x2,y2
    target_position: list[int] = field(default_factory=list)
    embeddings: np.ndarray = field(default_factory=list)


@dataclass
class CaptchaResultInfo:
    target_centers: Union[list[list[float]], None]
    img_name: str
    origin_img: np.ndarray = field(default_factory=list)
    bboxes: list[list[int]] = field(default_factory=list)


@dataclass
class GeetestRegInfo:
    type: str
    token: str
    geetest_challenge: str
    geetest_gt: str


@dataclass
class GeetestSuccessTimeCalc:
    succ_time: int = 0
    total_time: int = 0

    def calc_succ_rate(self):
        if self.total_time == 0:
            return 0
        return self.succ_time / self.total_time


class GaiaRequestIdentity(CustomBaseModel):
    """一次 gaia register / validate 请求使用的「设备身份」。

    必须与**触发 -352 的那个请求**同源（同一 buvid / 指纹 / 会话 / 版本 / 出口）：
    服务端据这些字段判断「来领挑战的是不是同一台设备」，
    身份不一致时的表现就是固定的 ``{"code":100000,"message":"验证码获取失败"}``。

    字段全部按 gRPC metadata 的取值填充，不做任何编造：设备上没有的就留空，
    留空的字段在请求里**不会**被发送（空值头本身就是可疑特征）。
    """

    buvid: str = ""
    fp_local: str = ""
    fp_remote: str = ""
    session_id: str = ""
    guest_id: str = ""
    ticket: str = ""
    # App 自证身份：statistics.version / build 必须与 UA 里的一致，见 GeetestHandler 的对齐逻辑
    version: str = ""
    build: str = ""
    channel: str = ""
    device_model: str = ""
    osver: str = ""

    def merged_with(self, other: "GaiaRequestIdentity") -> "GaiaRequestIdentity":
        """``other`` 里非空的字段覆盖本对象（用于「调用方传入 > UA 解析」的优先级）。"""
        updates = {
            key: value
            for key, value in other.model_dump().items()
            if isinstance(value, str) and value
        }
        return self.model_copy(update=updates) if updates else self


class GaiaRequestSnapshot(CustomBaseModel):
    """一次 gaia 请求的参数 / 请求头快照。

    起作用的是「单测把它整份比对」：线上参数一旦再漂移（少一个身份头、
    version 与 UA 又对不上），用例会直接失败，而不是等 8,184 条 100000。
    """

    url: str
    params: list[tuple[str, str]] = Field(default_factory=list)
    headers: list[tuple[str, str]] = Field(default_factory=list)

    @property
    def params_dict(self) -> dict[str, str]:
        return dict(self.params)

    @property
    def headers_dict(self) -> dict[str, str]:
        return {key.lower(): value for key, value in self.headers}
