"""一次性清理 `bilidyndetail` 的空壳行（dynData 为空 / dynamic_id 为 '-1'、'0'）。

这些行是历史 bug 的产物：`upsert_DynDetail` 在 `dynData` 为空时仍执行 INSERT，
每抓失败一条动态就留一行 `dynamic_id='-1'`、`dynData NULL` 的空壳
（生产累计 96,908 行）。危害有两个：

1. 占磁盘但没有任何内容（dyndata 大字段本身就是最大表）；
2. `dynamic_id_int = -1` 反解出 2017-07，会把冷数据归档的起点拖到 2017 年，
   每轮归档都从 2017 开始空跑上百个空月份（2026-12-03 那轮跑了 73 分钟、0 产物）。

写入侧已修复（`dynData` 为空直接 return，见 `DynDetailSqlHelperMysqlVer`），
本脚本只负责把存量清掉。清理是 `DELETE ... LIMIT` 分批执行，可重复运行。

用法（在 be-bilibili-crawler 目录下）：

    # 只看有多少行（不动数据）
    python -m scripts.database.clean_empty_dyndetail --dry-run

    # 先小批量试删 10 批（默认每批 2000 行）
    python -m scripts.database.clean_empty_dyndetail --max-batches 10

    # 全量清理
    python -m scripts.database.clean_empty_dyndetail
"""

import argparse
import asyncio
import json
import os
import sys

# 手动入口没有 main.py 的启动引导：gRPC protobuf 生成代码以 `bilibili.*` 顶层包导入，
# 需要把 GrpcProto 目录加进 sys.path（本脚本的 import 链会拉起 GrpcSrc）。
sys.path.append(
    os.path.join(
        os.path.dirname(
            os.path.dirname(
                os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            )
        ),
        "Service/GrpcModule/Grpc/GrpcProto",
    )
)

from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (  # noqa: E402
    grpc_sql_helper,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="清理 bilidyndetail 的空壳行（dynData 为空 / dynamic_id 为 -1、0）"
    )
    parser.add_argument(
        "--batch-size", type=int, default=2000, help="每批删除行数（默认 2000）"
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=0,
        help="最多删多少批（0=不限），用于先小规模验证",
    )
    parser.add_argument("--dry-run", action="store_true", help="只统计，不删除")
    return parser.parse_args()


async def _main() -> None:
    args = _parse_args()
    try:
        matched = await grpc_sql_helper.count_empty_dyn_detail()
        deleted = 0
        if not args.dry_run and matched:
            deleted = await grpc_sql_helper.delete_empty_dyn_detail(
                batch_size=args.batch_size, max_batches=args.max_batches
            )
        remaining = await grpc_sql_helper.count_empty_dyn_detail()
    finally:
        # 脚本退出前显式释放连接池，否则 aiomysql 的连接在解释器关闭时析构
        # 会抛 "Event loop is closed"（无害但会污染运维看到的结果输出）
        await grpc_sql_helper.engine.dispose()
    print(
        json.dumps(
            {
                "matched_before": matched,
                "deleted": deleted,
                "remaining": remaining,
                "dry_run": args.dry_run,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    asyncio.run(_main())
