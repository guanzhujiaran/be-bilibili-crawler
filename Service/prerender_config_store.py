"""前端预渲染 API 目标的持久化（crawler runtime 目录，2.73.0）。

这个配置项由后台管理页写入，构建脚本读取，用来在 `nuxt generate` 阶段把
SSR 取数指向正确的站点地址。存放位置与 `llm_apis.json` / `crawler_push_switch.json`
一致，都是 `RUNTIME_DIR` 下的本地 JSON —— 单值、低频写、无查询需求，
引入数据库只会增加迁移与连接成本。

写入沿用 `mkstemp` + `os.replace` 原子覆盖：构建脚本与接口读者只会看到
旧的或新的完整文件，不会读到半截内容。
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path

from loguru import logger
from pydantic import BaseModel, Field

from CONFIG import settings

__all__ = [
    "PrerenderConfig",
    "config_file_path",
    "load_persisted",
    "save_persisted",
]

_FILE_NAME = "prerender_config.json"
_FILE_VERSION = 1


class PrerenderConfig(BaseModel):
    """对外契约：前端构建期的 SSR 取数目标。"""

    api_target: str = Field(
        default="",
        description="前端构建期 SSR 取数目标（http(s) URL，空串表示使用构建默认值）",
    )


class _PrerenderConfigFile(BaseModel):
    """磁盘文件结构（带版本号，遇到未知版本一律按不可用回退默认值）。"""

    version: int = Field(default=_FILE_VERSION)
    updated_at: int = Field(default=0)
    api_target: str = Field(default="")


def _runtime_dir() -> Path:
    raw = (settings.RUNTIME_DIR or "").strip()
    return Path(raw) if raw else Path(__file__).resolve().parents[1] / "runtime"


def config_file_path() -> Path:
    return _runtime_dir() / _FILE_NAME


def load_persisted() -> PrerenderConfig:
    """读取持久化值；文件缺失 / 损坏 / 版本不匹配时返回空配置（不抛错）。"""
    path = config_file_path()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        record = _PrerenderConfigFile.model_validate(raw)
        if record.version != _FILE_VERSION:
            return PrerenderConfig()
        return PrerenderConfig(api_target=record.api_target.strip())
    except FileNotFoundError:
        return PrerenderConfig()
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[prerender_config] 读取失败，按未配置处理: {path} {e}")
        return PrerenderConfig()


def save_persisted(config: PrerenderConfig) -> Path:
    """校验并原子覆盖写入，返回文件路径。非法目标抛 ``ValueError``（路由层转 400）。"""
    target = (config.api_target or "").strip().rstrip("/")
    if target and not (target.startswith("http://") or target.startswith("https://")):
        raise ValueError("预渲染 API 目标必须是 http(s) 开头的 URL，或留空使用默认值")

    path = config_file_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = _PrerenderConfigFile(
        version=_FILE_VERSION,
        updated_at=int(time.time()),
        api_target=target,
    ).model_dump(mode="json")
    fd, tmp_path = tempfile.mkstemp(prefix=f".{_FILE_NAME}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        # 这是公开站点地址、不是密钥：用 0644 让宿主机上的构建脚本也能读到
        # （容器以 root 写入 0600 时，宿主机普通用户会 PermissionError）。
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    logger.info(f"[prerender_config] 已保存前端预渲染 API 目标: {path}")
    return path
