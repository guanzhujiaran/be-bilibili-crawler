"""数据报告（周报 / 月报）存取（2.73.0）。

生成逻辑在 `generator` 模块，仅 crawler 角色的定时任务使用；
这里不做 eager import，避免只读查询服务因为引入控制器而把生成链路也带上。
"""

from Service.DataReport.sql_helper import report_sql_helper

__all__ = ["report_sql_helper"]
