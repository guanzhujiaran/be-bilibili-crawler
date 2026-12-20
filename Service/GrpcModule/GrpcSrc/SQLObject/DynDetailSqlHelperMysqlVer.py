# -*- coding: utf-8 -*-
import ast
import asyncio
import datetime
import json
import time
from copy import deepcopy
from dataclasses import dataclass
from typing import Literal, List, Sequence, Union, Optional
import numpy as np
from sqlalchemy import (
    select,
    and_,
    exists,
    func,
    case,
    String,
    text,
    or_,
    JSON,
    delete,
    update,
)
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.orm import selectinload
from CONFIG import CONFIG, settings
from Models.lottery_database.bili.LotteryDataBaseQueryModels import (
    BiliLotDataQueryModel,
)
from Models.lottery_database.bili.LotteryDataModels import (
    BiliLotStatisticRankTypeEnum,
    BiliUserInfoSimple,
    AtariLotRankEnum,
    LotteryDataSortEnum,
    SortOrderEnum,
)
from Models.lottery_database.bili.comm import BiliLotDataStatusEnum, LotteryBusinessType
from Utils.通用.Common import log_sql_retry_wrapper
from Utils.通用.LogAggregator import LogAggregator
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts, ts_2_fake_dynamic_id
from Service.GrpcModule.GrpcSrc.SQLObject.models import (
    Bilidyndetail,
    Lotdata,
    ArticlePubRecord,
    BiliUserInfo,
    BiliAtariInfo,
    LotExtraInfo,
)
from dao.base.sqlHelperBase import SqlHelperBase
from dao.biliLotteryStatisticSqlHelper import lottery_data_statistic_sql_helper


#: 过期动态写入守卫的小时级日志聚合（同一窗口只输出 1 条 WARNING + 抑制计数）
_dyn_detail_write_guard_agg = LogAggregator(interval=3600.0)


def _resolve_dynamic_created_ts(
    dynamic_id: str | int | None, dynamic_created_time: str | None
) -> int | None:
    """解析动态发布时间戳（秒）；无法解析返回 None。

    优先用 dynamic_id 内嵌时间（与归档表分片口径一致）；`-1` / `0` 等占位值
    不能套公式（反解出 2017 年），退回 dynamic_created_time 文本。
    """
    try:
        raw_id = int(str(dynamic_id))
    except (TypeError, ValueError):
        raw_id = 0
    if raw_id > 0:
        try:
            ts = int(dynamic_id_2_ts(raw_id))
            if ts > 0:
                return ts
        except (TypeError, ValueError, OverflowError):
            pass
    if dynamic_created_time:
        try:
            return int(
                time.mktime(
                    time.strptime(
                        str(dynamic_created_time)[:19], "%Y-%m-%d %H:%M:%S"
                    )
                )
            )
        except (TypeError, ValueError):
            return None
    return None


def _write_guard_keep_days() -> int:
    """写入守卫保留天数：显式配置优先，0 跟随 dyndetail 冷归档窗口。"""
    configured = int(getattr(settings, "COLD_ARCHIVE_WRITE_GUARD_KEEP_DAYS", 0) or 0)
    if configured > 0:
        return configured
    return int(getattr(settings, "COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL", 0) or 0)


@dataclass(frozen=True)
class DynDetailBreakpoint:
    """动态详情表的增量断点。

    Attributes:
        rid: 下一轮应当从这里开始爬（库内最大有效 rid + 1）。
        latest_dynamic_ts: 库里最近一条真实动态的发布时间（秒级），
            用于判断断点是否已经落后太多（落后太多时补中间历史不现实）。
    """

    rid: int
    latest_dynamic_ts: int | None


class SQLHelper(SqlHelperBase):
    def __init__(self, mysql_db_url: str | None = None):
        # 爬虫专用连接池，设置 is_crawler=True
        if mysql_db_url is None:
            mysql_db_url = CONFIG.database.MYSQL.dyn_detail_URI
        super().__init__(mysql_db_url=mysql_db_url, is_crawler=True)

    # region 返回和提交内容预处理

    @classmethod
    def _process_2_save_data(cls, orig_list_dict: list[dict]) -> list[dict]:
        """
        对存入数据预处理，将dict转化为str(dict)
        :param orig_list_dict:
        :return:
        """
        for _dic in orig_list_dict:
            for k, v in _dic.items():
                if type(v) == dict or type(v) == list:
                    _dic[k] = json.dumps(v, ensure_ascii=False)
        return orig_list_dict

    def preprocess_ret_data(self, data):
        """
        对取出的数据进行预处理，包括转换字符串表示的字典、处理大整数（大于9007199254740991）转为字符串以避免精度丢失。
        该函数能够处理嵌套的字典和列表。
        :param data: 输入的数据，可以是字典或列表
        :return: 处理后的数据
        """
        if isinstance(data, dict):
            for k, v in list(data.items()):
                if isinstance(v, str):
                    try:
                        literal_value = ast.literal_eval(v)
                        if isinstance(literal_value, dict) or isinstance(
                            literal_value, list
                        ):
                            data[k] = self.preprocess_ret_data(literal_value)
                        else:
                            data[k] = literal_value
                    except (ValueError, SyntaxError):
                        # 如果解析失败，则保留原值
                        pass
                elif isinstance(v, int) and v > 9007199254740991:
                    data[k] = str(v)
                else:
                    data[k] = self.preprocess_ret_data(v)
        elif isinstance(data, list):
            for i, item in enumerate(data):
                if isinstance(item, str):
                    try:
                        literal_value = ast.literal_eval(item)
                        if isinstance(literal_value, dict) or isinstance(
                            literal_value, list
                        ):
                            data[i] = self.preprocess_ret_data(literal_value)
                        else:
                            data[i] = literal_value
                    except (ValueError, SyntaxError):
                        # 如果解析失败，则保留原值
                        pass
                elif isinstance(item, int) and item > 9007199254740991:
                    data[i] = str(item)
                else:
                    data[i] = self.preprocess_ret_data(item)
        return data

    # endregion

    # region 查询相关信息
    async def get_lost_lots(
        self, limit_ts: int = 7 * 3600 * 24
    ) -> Sequence[Union[Bilidyndetail, Lotdata]]:
        """
        获取主表中lot_id存在，但抽奖信息表中不存在数据的lot_id和rid信息
        :return:
        """
        if limit_ts:
            target_ts = int(time.time()) - limit_ts
            fake_dynamic_id = ts_2_fake_dynamic_id(int(target_ts))
        else:
            fake_dynamic_id = 0
        # 使用左连接，并过滤掉Lotdata表中存在对应lottery_id的记录
        query = (
            select(Bilidyndetail)
            .join(Lotdata, Bilidyndetail.lot_id == Lotdata.lottery_id, isouter=True)
            .where(
                and_(
                    Bilidyndetail.lot_id.isnot(None),
                    Lotdata.lottery_id.is_(None),
                    Bilidyndetail.dynamic_id_int > fake_dynamic_id,
                )
            )
            .order_by(Bilidyndetail.dynamic_id_int.desc())
        )

        async with self.async_session() as session:
            result = await session.execute(query)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def get_discountious_rids(self) -> Sequence[int]:
        """
        获取最大值和最小值之间不连续的rid，也就是那些可能获取失败了rid（rid最近的30万条数据）
        :return:
        """
        async with self.async_session() as session:
            # 子查询：获取最近的30万条记录
            subquery = (
                select(Bilidyndetail.rid_int)
                .order_by(Bilidyndetail.rid_int.desc())
                .limit(300000)
                .alias("t1")
            )
            # 主查询：查找缺失的rid值
            query = (
                select((subquery.c.rid_int + 1).label("x"))
                .where(
                    and_(
                        ~exists().where(
                            Bilidyndetail.rid_int == (subquery.c.rid_int + 1)
                        ),
                        (subquery.c.rid_int + 1) > 0,
                        func.length(func.cast(subquery.c.rid_int + 1, String)) < 18,
                    )
                )
                .order_by("x")
            )

            async with self.async_session() as session:
                result = await session.execute(query)
                ret_row = [int(row.x) for row in result]

            return ret_row

    @log_sql_retry_wrapper()
    async def get_all_dynamic_detail_by_dynamic_id(
        self, dynamic_id: str
    ) -> Bilidyndetail | None:
        """
        根据动态id获取特定动态详情
        :param dynamic_id: 动态id
        :return:[{...}, {...}] dynAllDetail dict
        """
        async with self.async_session() as session:
            sql = (
                select(Bilidyndetail)
                .where(Bilidyndetail.dynamic_id_int == int(dynamic_id))
                .limit(1)
            )
            result = await session.execute(sql)
            return result.scalars().first()

    @log_sql_retry_wrapper()
    async def get_all_dynamic_detail_by_rid(self, rid: str) -> Bilidyndetail | None:
        """
        根据动态id获取特定动态详情
        :param rid: 动态rid
        :return: Bilidyndetail
        """
        async with self.async_session() as session:
            sql = (
                select(Bilidyndetail).where(Bilidyndetail.rid_int == int(rid)).limit(1)
            )
            result = await session.execute(sql)
            return result.scalars().first()

    @log_sql_retry_wrapper()
    async def get_lotDetail_by_lot_id(self, lot_id: int) -> Lotdata | None:
        """
        根据动态id获取所有详情
        :param lot_id: 动态id
        :return:[{...}, {...}] dynAllDetail dict
        """
        async with self.async_session() as session:
            sql = select(Lotdata).where(Lotdata.lottery_id == lot_id).limit(1)
            result = await session.execute(sql)
            return result.scalars().first()

    @log_sql_retry_wrapper()
    async def get_lotDetail_ls_by_lot_ids(
        self, lot_id_ls: List[int]
    ) -> Sequence[Lotdata]:
        async with self.async_session() as session:
            sql = select(Lotdata).where(Lotdata.lottery_id.in_(lot_id_ls))
            result = await session.execute(sql)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def get_rid_bili_dyn_detail(
        self, is_asc: bool = False, is_available_data: bool = False
    ) -> Bilidyndetail | None:
        where_clause = [func.length(Bilidyndetail.rid_int) < 18]
        if is_available_data:
            where_clause.append(Bilidyndetail.dynamic_id_int > 0)
        async with self.async_session() as session:
            if is_asc:
                result = await session.execute(
                    select(Bilidyndetail)
                    .where(*where_clause)
                    .order_by(Bilidyndetail.rid_int.asc())
                    .limit(1)
                )
                return result.scalars().first()
            batch_size = 1000
            # 查询指定数量的rid，按降序排列
            result = await session.execute(
                select(Bilidyndetail.rid_int)
                .where(*where_clause)
                .order_by(Bilidyndetail.rid_int.desc())
                .limit(batch_size)
            )

            rids = np.array(
                [int(row[0]) for row in result], dtype=np.int64
            )  # 将rid转换为NumPy数组

            if len(rids) == 0:
                return None

            # 计算相邻rid之间的差异
            differences = rids[:-1] - rids[1:]

            # 找到第一个不连续的位置
            first_non_consecutive_idx = np.where(differences != 1)[0]

            if len(first_non_consecutive_idx) > 0:
                max_consecutive_id = rids[first_non_consecutive_idx[0]]
            else:
                max_consecutive_id = rids[-1]

            # 查询并返回完整的Bilidyndetail记录
            detail_result = await session.execute(
                select(Bilidyndetail)
                .where(Bilidyndetail.rid_int == max_consecutive_id)
                .limit(1)
            )
            return detail_result.scalars().first()

    async def get_latest_rid(self) -> int | None:
        """库里的增量断点 rid；空库返回 None。"""
        breakpoint = await self.get_latest_rid_breakpoint()
        return breakpoint.rid if breakpoint else None

    @log_sql_retry_wrapper()
    async def get_latest_rid_breakpoint(self) -> DynDetailBreakpoint | None:
        """取增量断点 + 最近一条真实动态的发布时间；空库返回 None。

        断点 = 「库内最大有效 rid + 1」，只按真实入库情况前进：
        失败 rid 不会写进 bilidyndetail，因此**不能**再往后退去找「最大连续段」——
        那样会把上一轮失败 rid 之前的一整段重新扫一遍，游标几乎不前进
        （2026-12-11 生产事故：10 小时只推进 1.84 万 rid）。
        失败 rid 的补跑由 ``crawl_failed_task`` 的 pending 批次
        （``load_retry_params`` → ``run(pre_params=...)``）与 sweep 负责，
        与游标位置解耦。

        ``latest_dynamic_ts`` 仍按 ``dynamic_id_int`` 倒序取真实动态的发布时间，
        现仅供调用方作为内容时间滞后告警指标；断点有效性以持久化扫描游标为准，
        该查询在游标文件缺失时作为兜底。
        """
        async with self.async_session() as session:
            # 有效 rid：长度 < 18 的（异常长 id 来自历史脏数据 / 非动态 rid）
            max_rid_res = await session.execute(
                select(func.max(Bilidyndetail.rid_int)).where(
                    func.length(Bilidyndetail.rid_int) < 18
                )
            )
            max_rid = max_rid_res.scalar()
            if max_rid is None:
                return None

            # 动态 id 随发布时间单调递增，用 dynamic_id_int 倒序取到的就是「最近一条真实
            # 动态」；dynamic_id = -1 的记录表示动态已被删除，不能作为时间参考。
            latest_time_res = await session.execute(
                select(Bilidyndetail.dynamic_created_time)
                .where(
                    and_(
                        Bilidyndetail.dynamic_id_int > 0,
                        Bilidyndetail.dynamic_created_time.isnot(None),
                    )
                )
                .order_by(Bilidyndetail.dynamic_id_int.desc())
                .limit(1)
            )
            raw_latest_time = latest_time_res.scalar()
            latest_dynamic_ts = None
            if raw_latest_time:
                try:
                    latest_dynamic_ts = int(
                        time.mktime(
                            time.strptime(raw_latest_time, "%Y-%m-%d %H:%M:%S")
                        )
                    )
                except (TypeError, ValueError):
                    # 时间格式异常（历史导入 / 人工改库）时退化为「无时间参考」，
                    # 交给调用方走锚点重定位，不能让整个断点查询失败
                    self.log.warning(
                        f"bilidyndetail.dynamic_created_time 格式异常：{raw_latest_time!r}"
                    )

            return DynDetailBreakpoint(
                rid=int(max_rid) + 1,
                latest_dynamic_ts=latest_dynamic_ts,
            )

    @log_sql_retry_wrapper()
    async def get_earliest_lot_dynamic_ids_since(
        self, *, since_ts: int, limit: int = 3
    ) -> list[int]:
        """取 since_ts 之后**最早**发布的抽奖动态 id（按发布时间升序）。

        官方抽奖（business_type=1）与充电抽奖（business_type=12）的 business_id 就是
        动态 id；预约抽奖（10）存的是预约 sid，不能用来反查动态，必须排除。

        返回窗口内最早而不是最新：调用方要用它把整个保留窗口（冷归档 keep_days）
        的动态从窗口起点重新灌一遍，用最新动态当锚点只会回补最近几天。
        """
        async with self.async_session() as session:
            stmt = (
                select(Lotdata.business_id)
                .where(
                    and_(
                        Lotdata.business_type.in_((1, 12)),
                        Lotdata.business_id.isnot(None),
                        # 动态 id 是 18~19 位，预约 sid 只有 6~7 位，用长度下界排除
                        Lotdata.business_id > 10**10,
                        Lotdata.ts >= since_ts,
                    )
                )
                .order_by(Lotdata.ts.asc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            return [int(row[0]) for row in result if row[0] is not None]

    @log_sql_retry_wrapper()
    async def query_dynData_by_key_word(
        self, key_word_list: [str], between_ts: List[int] | None = None
    ) -> Sequence[Bilidyndetail]:
        """
        通过like查询需要的动态
        :param key_word_list:
        :param between_ts:
        :return:
        """
        async with self.async_session() as session:
            stmt = select(Bilidyndetail)
            # 动态生成like条件
            conditions = [
                Bilidyndetail.dynData.like(f"%{keyword}%") for keyword in key_word_list
            ]
            if between_ts and type(between_ts) == list and len(between_ts) == 2:
                between_ts.sort()
                conditions.append(
                    and_(
                        func.STR_TO_DATE(
                            Bilidyndetail.dynamic_created_time, "%Y-%m-%d %H:%i:%s"
                        )
                        >= func.FROM_UNIXTIME(between_ts[0]),
                        func.STR_TO_DATE(
                            Bilidyndetail.dynamic_created_time, "%Y-%m-%d %H:%i:%s"
                        )
                        <= func.FROM_UNIXTIME(between_ts[1]),
                    )
                )
            stmt = stmt.where(and_(*conditions)).order_by(
                Bilidyndetail.dynamic_id_int.desc()
            )

            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def query_dynData_by_date(
        self, between_ts: list[int] = None
    ) -> Sequence[Bilidyndetail]:
        """
        通过日期查询需要的动态，默认查询当天
        :param between_ts:
        :param RegExp:
        :return:
        """
        async with self.async_session() as session:
            if between_ts is None:
                today_start = datetime.datetime.now().replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                today_end = (
                    today_start
                    + datetime.timedelta(days=1)
                    - datetime.timedelta(seconds=1)
                )
                between_ts = [int(today_start.timestamp()), int(today_end.timestamp())]
            if len(between_ts) != 2:
                raise ValueError("错误的日期间隔")

                # 使用 FROM_UNIXTIME 将 Unix 时间戳转换为 MySQL 的日期时间格式
            between_fake_dyn_id = [
                ts_2_fake_dynamic_id(between_ts[0]) - 10000000000,
                ts_2_fake_dynamic_id(between_ts[1]) + 10000000000,
            ]

            stmt = (
                select(Bilidyndetail)
                .where(
                    and_(
                        Bilidyndetail.dynamic_id_int >= between_fake_dyn_id[0],
                        Bilidyndetail.dynamic_id_int <= between_fake_dyn_id[1],
                    )
                )
                .order_by(
                    func.STR_TO_DATE(
                        Bilidyndetail.dynamic_created_time, "%Y-%m-%d %H:%i:%s"
                    ).desc()
                )
            )

            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def query_lot_data_by_business_id(
        self, business_id: int | str
    ) -> Lotdata | None:
        async with self.async_session() as session:
            sql = (
                select(Lotdata)
                .where(Lotdata.business_id == business_id)
                .order_by(Lotdata.business_id.desc())
                .limit(1)
            )
            result = await session.execute(sql)
            return result.scalars().first()

    @log_sql_retry_wrapper()
    async def query_official_lottery_by_timelimit(
        self, time_limit: int = 24 * 3600, order_by_ts_desc=True
    ) -> Sequence[Lotdata]:
        """
        通过日期查询需要的动态，默认查询当天
        :return:
        """
        async with self.async_session() as session:
            now_ts = int(time.time())
            target_ts = now_ts + time_limit

            stmt = select(Lotdata).where(
                and_(
                    Lotdata.status == 0,
                    Lotdata.business_type == 1,
                    Lotdata.lottery_time >= now_ts,
                    Lotdata.lottery_time <= target_ts,
                )
            )
            if order_by_ts_desc:
                stmt = stmt.order_by(Lotdata.lottery_time.desc())
            else:
                stmt = stmt.order_by(Lotdata.lottery_time.asc())

            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def query_lottery(
        self, q: BiliLotDataQueryModel
    ) -> tuple[Sequence[Lotdata], int]:
        """
        通过查询模型查询抽奖动态记录
        :param q: BiliLotDataQueryModel 查询模型，包含分页、筛选等参数
        :return: (记录列表, 总数)
        """
        now_ts = int(time.time())
        base_conditions = [
            Lotdata.business_type == q.business_type.value,
        ]
        # 状态筛选：未显式指定时默认按「未开奖」过滤，只返回仍可参与
        # （status=未开奖 且 lottery_time 未过期）的记录，避免把已开奖/已取消/已删除的
        # 数据返回给 RPA、前端等调用方
        effective_status = (
            q.status if q.status is not None else BiliLotDataStatusEnum.UNFINISHED
        )
        base_conditions.append(Lotdata.status == effective_status.value)

        if effective_status is BiliLotDataStatusEnum.UNFINISHED:
            base_conditions.append(Lotdata.lottery_time >= now_ts)

        # 时间范围筛选
        if q.start_ts is not None:
            base_conditions.append(Lotdata.lottery_time >= q.start_ts)

        if q.end_ts is not None:
            base_conditions.append(Lotdata.lottery_time <= q.end_ts)

        # sender_uid 筛选
        if q.sender_uid is not None:
            base_conditions.append(Lotdata.sender_uid == q.sender_uid)

        # business_id 白名单筛选（跨库场景由业务层先查出 ids 再下推，
        # 与分页/count 使用同一组条件，保证 total 与每页条数一致）
        if q.business_id_in is not None:
            if not q.business_id_in:
                # 空集合语义是「无匹配」，直接短路，避免 IN () 语法错误
                return [], 0
            base_conditions.append(Lotdata.business_id.in_(q.business_id_in))

        # 参与人数范围筛选
        if q.min_participants is not None:
            base_conditions.append(Lotdata.participants >= q.min_participants)

        if q.max_participants is not None:
            base_conditions.append(Lotdata.participants <= q.max_participants)

        # 关键词筛选（对抽奖结果描述做 LIKE 模糊匹配）
        if q.keyword is not None and q.keyword.strip():
            base_conditions.append(
                Lotdata.lottery_result.like(f"%{q.keyword.strip()}%")
            )

        # 大奖筛选：通过子表 t_lot_extra_info 过滤
        if q.is_grand_prize is True:
            grand_subq = select(LotExtraInfo.lottery_id).where(
                LotExtraInfo.is_grand_prize == 1
            )
            base_conditions.append(Lotdata.lottery_id.in_(grand_subq))
        elif q.is_grand_prize is False:
            # 非大奖 = 子表中没有记录，或子表中 is_grand_prize=0
            grand_subq = select(LotExtraInfo.lottery_id).where(
                LotExtraInfo.is_grand_prize == 1
            )
            base_conditions.append(Lotdata.lottery_id.not_in(grand_subq))

        # 时间快捷筛选（优先级高于单独的 start_ts/end_ts）
        if q.created_at_preset is not None:
            days = int(q.created_at_preset.value.replace("d", ""))
            threshold = datetime.datetime.fromtimestamp(now_ts - days * 86400)
            base_conditions.append(Lotdata.created_at >= threshold)
        if q.pub_time_preset is not None:
            days = int(q.pub_time_preset.value.replace("d", ""))
            base_conditions.append(Lotdata.ts >= (now_ts - days * 86400))

        # 构建查询语句（仅查主表 lotdata，extra_info 由调用方通过 get_extra_info_map 独立批量查询）
        stmt = select(Lotdata).where(and_(*base_conditions))

        # 排序：优先使用 q.sort_by，否则按 lottery_time 升序
        if q.sort_by is not None:
            sort_column = getattr(Lotdata, q.sort_by.value, Lotdata.lottery_time)
            if q.sort_order == SortOrderEnum.asc:
                stmt = stmt.order_by(sort_column.asc())
            else:
                stmt = stmt.order_by(sort_column.desc())
        else:
            stmt = stmt.order_by(Lotdata.lottery_time.asc())

        # 应用分页：page_num 从 1 开始，offset 由 BiliLotDataQueryModel.offset 统一计算
        # 未给分页参数时默认 limit 1000，避免全量返回导致性能问题
        if q.page_num and q.page_size:
            stmt = stmt.limit(q.page_size).offset(q.offset)
        else:
            stmt = stmt.limit(1000)

        async with self.async_session() as session:
            result = await session.execute(stmt)
            records = result.scalars().all()

            # 使用覆盖索引进行 COUNT 查询，避免全表扫描
            count_stmt = select(func.count(Lotdata.lottery_id)).where(
                and_(*base_conditions)
            )
            count_result = await session.execute(count_stmt)
            total_count = count_result.scalar()

            return records, total_count

    @log_sql_retry_wrapper()
    async def search_lottery_fulltext(
        self, keyword: str, limit: int = 500, offset: int = 0
    ) -> tuple[Sequence[Lotdata], int]:
        """MySQL FULLTEXT(ngram) 关键词召回（进行中 / 未开奖抽奖）。

        依赖迁移 ``d5e6f7a8b9c0`` 创建的
        ``ft_lot_prize_cmt(first_prize_cmt, second_prize_cmt, third_prize_cmt)``
        FULLTEXT 索引（WITH PARSER ngram）。相比 LIKE：
        - 支持多关键词/中文子串召回，并按 BM25 相关性排序；
        - 12 万行全表也有索引可用，不会退化成逐行 LIKE。

        单字查询（如「卡」）低于 ngram_token_size=2，MATCH 不会命中，
        由调用方回退到 LIKE/2-gram 路径。
        """
        keyword = (keyword or "").strip()
        if not keyword:
            return [], 0
        now_ts = int(time.time())
        match_expr = (
            "MATCH(first_prize_cmt, second_prize_cmt, third_prize_cmt) "
            "AGAINST(:keyword IN NATURAL LANGUAGE MODE)"
        )
        count_stmt = text(
            f"""
            SELECT COUNT(*) FROM lotdata
            WHERE status = 0 AND lottery_time > :now_ts AND {match_expr}
            """
        )
        select_stmt = text(
            f"""
            SELECT *, {match_expr} AS ft_score
            FROM lotdata
            WHERE status = 0 AND lottery_time > :now_ts AND {match_expr}
            ORDER BY ft_score DESC, lottery_time ASC, lottery_id DESC
            LIMIT :limit OFFSET :offset
            """
        )
        async with self.async_session() as session:
            total = (
                await session.execute(
                    count_stmt, {"keyword": keyword, "now_ts": now_ts}
                )
            ).scalar_one()
            if total <= 0:
                return [], 0
            rows = (
                await session.execute(
                    select_stmt,
                    {
                        "keyword": keyword,
                        "now_ts": now_ts,
                        "limit": max(1, limit),
                        "offset": max(0, offset),
                    },
                )
            ).mappings().all()
            return [
                Lotdata(**{k: v for k, v in row.items() if k != "ft_score"})
                for row in rows
            ], int(total)

    @log_sql_retry_wrapper()
    async def search_lottery_by_keyword(
        self, keyword: str, limit: int = 10, offset: int = 0
    ) -> tuple[Sequence[Lotdata], int]:
        """按奖品文案字面匹配「进行中 / 未开奖」的抽奖（关键词搜索主路径）。

        只扫描 ``status=0`` 且未到开奖时间的少量行（生产约数百行），对一/二/三等奖
        文案做 LIKE；命中结果一定包含关键词，不会出现「搜显卡返回购物卡」。
        排序把「一等奖命中」放在最前，保证前端卡片标题（取一等奖）尽量就是用户
        搜到的奖品；同档按开奖时间升序。

        Args:
            keyword: 用户输入关键词（已由接口层做长度校验）。
            limit: 本页条数。
            offset: 跳过条数。

        Returns:
            (当前页 ORM 行, 命中总数)；无命中返回 ``([], 0)``。
        """
        keyword = (keyword or "").strip()
        if not keyword:
            return [], 0
        now_ts = int(time.time())

        def _escaped_like(text: str) -> str:
            # 转义 LIKE 通配符：用户输入 % / _ 时按字面匹配，避免「%」命中全表
            escaped = (
                text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            )
            return f"%{escaped}%"

        def _prize_conditions(pattern: str):
            return or_(
                Lotdata.first_prize_cmt.like(pattern, escape="\\"),
                Lotdata.second_prize_cmt.like(pattern, escape="\\"),
                Lotdata.third_prize_cmt.like(pattern, escape="\\"),
            )

        async def _count_and_page(conditions, order_by):
            async with self.async_session() as session:
                total = (
                    await session.execute(
                        select(func.count()).select_from(Lotdata).where(*conditions)
                    )
                ).scalar_one()
                if total <= 0:
                    return [], 0
                stmt = (
                    select(Lotdata)
                    .where(*conditions)
                    .order_by(*order_by)
                    .offset(max(0, offset))
                    .limit(max(1, limit))
                )
                rows = (await session.execute(stmt)).scalars().all()
                return list(rows), int(total)

        # 1) 完整关键词匹配
        full_pattern = _escaped_like(keyword)
        rows, total = await _count_and_page(
            [
                Lotdata.status == 0,
                Lotdata.lottery_time > now_ts,
                _prize_conditions(full_pattern),
            ],
            [
                # 一等奖命中优先，其次二等奖、三等奖
                case(
                    (Lotdata.first_prize_cmt.like(full_pattern, escape="\\"), 0),
                    (Lotdata.second_prize_cmt.like(full_pattern, escape="\\"), 1),
                    else_=2,
                ).asc(),
                Lotdata.lottery_time.asc(),
                Lotdata.lottery_id.desc(),
            ],
        )
        if total > 0 or len(keyword) <= 2:
            return rows, total

        # 2) 完整关键词无命中时按 2-gram 拆词再匹配：
        #    「苹果手机」→ 苹果 / 果手 / 手机，能命中「iPhone 18Pro或同价位手机」；
        #    「游戏笔记本」→ 游戏 / 戏笔 / 笔记 / 记本，避免直接落到语义检索的噪声结果。
        bigrams = list(dict.fromkeys(keyword[i : i + 2] for i in range(len(keyword) - 1)))
        bigram_conditions = [_prize_conditions(_escaped_like(bg)) for bg in bigrams]
        return await _count_and_page(
            [
                Lotdata.status == 0,
                Lotdata.lottery_time > now_ts,
                or_(*bigram_conditions),
            ],
            [Lotdata.lottery_time.asc(), Lotdata.lottery_id.desc()],
        )

    @log_sql_retry_wrapper()
    async def query_official_lottery_by_timelimit_page_offset(
        self, q: BiliLotDataQueryModel
    ) -> tuple[Sequence[Lotdata], int]:
        """
        查询官方抽奖（business_type=1），通过 BiliLotDataQueryModel 统一筛选
        :param q: BiliLotDataQueryModel，business_type 固定为 Official
        :return: (记录列表, 总数)
        """
        return await self.query_lottery(
            BiliLotDataQueryModel(
                business_type=LotteryBusinessType.Official,
                status=q.status,
                page_num=q.page_num,
                page_size=q.page_size,
                start_ts=q.start_ts,
                end_ts=q.end_ts,
                sender_uid=q.sender_uid,
                min_participants=q.min_participants,
                max_participants=q.max_participants,
                sort_by=q.sort_by,
                sort_order=q.sort_order,
                is_grand_prize=q.is_grand_prize,
                keyword=q.keyword,
                created_at_preset=q.created_at_preset,
                pub_time_preset=q.pub_time_preset,
            )
        )

    @log_sql_retry_wrapper()
    async def query_charge_lottery_by_timelimit_page_offset(
        self, q: BiliLotDataQueryModel
    ) -> tuple[Sequence[Lotdata], int]:
        """
        查询充电抽奖（business_type=12），通过 BiliLotDataQueryModel 统一筛选
        :param q: BiliLotDataQueryModel，business_type 固定为 Charge
        :return: (记录列表, 总数)
        """
        return await self.query_lottery(
            BiliLotDataQueryModel(
                business_type=LotteryBusinessType.Charge,
                status=q.status,
                page_num=q.page_num,
                page_size=q.page_size,
                start_ts=q.start_ts,
                end_ts=q.end_ts,
                sender_uid=q.sender_uid,
                min_participants=q.min_participants,
                max_participants=q.max_participants,
                sort_by=q.sort_by,
                sort_order=q.sort_order,
                is_grand_prize=q.is_grand_prize,
                keyword=q.keyword,
                created_at_preset=q.created_at_preset,
                pub_time_preset=q.pub_time_preset,
            )
        )

    # endregion

    # region 更新和新增内容
    @log_sql_retry_wrapper()
    async def upsert_DynDetail(
        self,
        doc_id: str | int,
        dynamic_id: str | int,
        dynData: dict | None,
        lot_id: str | int | None,
        dynamic_created_time: str | None,
    ):
        # dynData 为空（动态已被删除 / gRPC 返回空 item）时直接返回，不落任何行：
        # 之前仍然 INSERT，导致每条失败抓取留下一条 dynamic_id='-1'、dynData NULL
        # 的空壳行（生产累计 96,908 行），既占磁盘，又因为 dynamic_id_int=-1
        # 反解出 2017-07 把冷数据归档起点拖到 2017 年，每轮白跑上百个空月份。
        if not dynData:
            self.log.debug(
                f"dynData 为空，跳过写入：rid={doc_id} dynamic_id={dynamic_id}"
            )
            return
        # 写入侧防回灌（默认关闭，观察一周后再开）：已归档删除窗口外的旧动态
        # 被回补/重扫时直接跳过，避免「删完又长回」。抽奖信息导出只读最近
        # LOT_DYN_INFO_MONTHS 个完整月（远小于 keep_days 窗口），不依赖窗口外动态。
        if getattr(settings, "COLD_ARCHIVE_WRITE_GUARD_ENABLED", False):
            keep_days = _write_guard_keep_days()
            if keep_days > 0:
                created_ts = _resolve_dynamic_created_ts(
                    dynamic_id, dynamic_created_time
                )
                cutoff_ts = int(time.time()) - keep_days * 86400
                if created_ts is not None and created_ts < cutoff_ts:
                    decision = _dyn_detail_write_guard_agg.hit(
                        "dyn_detail_expired_write"
                    )
                    if decision.allowed:
                        self.log.warning(
                            f"event=dyn_detail_write_guard_skipped "
                            f"keep_days={keep_days} "
                            f"skipped_last_hour={decision.suppressed + 1} "
                            f"last_dynamic_id={dynamic_id} "
                            f"last_created_ts={created_ts}"
                        )
                    return
        async with self.async_session() as session:
            parsed_dyn_data = json.dumps(dynData, ensure_ascii=False)
            if lot_id:
                sql = """
                      INSERT
                      IGNORE INTO lotdata (lottery_id)
    VALUES (:lottery_id); \
                      """
                await session.execute(text(sql), {"lottery_id": lot_id})
            stmt = (
                insert(Bilidyndetail)
                .values(
                    rid=doc_id,
                    dynamic_id=dynamic_id,
                    dynData=parsed_dyn_data,
                    lot_id=lot_id,
                    dynamic_created_time=dynamic_created_time,
                )
                .on_duplicate_key_update(
                    dynamic_id=dynamic_id,
                    dynData=parsed_dyn_data,
                    lot_id=lot_id,
                    dynamic_created_time=dynamic_created_time,
                )
            )

            await session.execute(stmt)
            await session.commit()

    # endregion

    # region 历史脏数据清理（一次性脚本用：scripts/database/clean_empty_dyndetail）
    @staticmethod
    def _empty_dyn_detail_condition():
        """空壳行条件：`dynData` 为空，或 `dynamic_id` 是失败抓取的占位值。"""
        return or_(
            Bilidyndetail.dynData.is_(None),
            Bilidyndetail.dynamic_id.in_(("-1", "0")),
        )

    @log_sql_retry_wrapper()
    async def count_empty_dyn_detail(self) -> int:
        """统计空壳行数量（只读，供清理脚本先看规模）。"""
        async with self.async_session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(Bilidyndetail)
                    .where(self._empty_dyn_detail_condition())
                )
            ).scalar()
        return int(count or 0)

    @log_sql_retry_wrapper()
    async def delete_empty_dyn_detail(
        self, batch_size: int = 2000, max_batches: int = 0
    ) -> int:
        """按 `DELETE ... LIMIT` 分批删除空壳行，返回删除行数。

        这些行没有 `dynData`（无法归档出任何内容）、也无法关联抽奖，属于纯垃圾；
        分批删除是为了避免一次大事务把 undo / binlog 打爆，也方便中途中断。
        `max_batches > 0` 时只删这么多批，便于先小规模验证。
        """
        # 用原生 SQL 而不是 `delete(...).limit(...)`：SQLAlchemy 2.x 的 Delete
        # 构造器没有 limit()，MySQL 方言的 `DELETE ... LIMIT` 只能手写。
        sql = text(
            """
            DELETE FROM bilidyndetail
            WHERE dynData IS NULL OR dynamic_id IN ('-1', '0')
            LIMIT :batch_size
            """
        )
        deleted = 0
        batches = 0
        while True:
            async with self.async_session() as session:
                result = await session.execute(sql, {"batch_size": batch_size})
                await session.commit()
            affected = int(result.rowcount or 0)
            deleted += affected
            batches += 1
            if affected < batch_size:
                break
            if max_batches and batches >= max_batches:
                break
        return deleted

    # endregion

    @classmethod
    def process_resp_data_dict_2_lotdata(cls, lot_data_resp_data: dict) -> Lotdata:
        lot_data_dict = deepcopy(lot_data_resp_data)
        # 获取Lotdata的所有列名
        columns = Lotdata.__table__.columns.keys()

        # 分离出不在Lotdata模型中的键值对
        custom_extra = {
            k: lot_data_dict.pop(k)
            for k in list(lot_data_dict.keys())
            if k not in columns and k != "lottery_id"
        }
        if custom_extra:
            lot_data_dict["custom_extra_key"] = json.dumps(custom_extra)
        else:
            lot_data_dict["custom_extra_key"] = None
        cls._process_2_save_data([lot_data_dict])
        return Lotdata(**lot_data_dict)

    @log_sql_retry_wrapper()
    async def upsert_lot_detail(self, lot_data_dict: dict):
        """
        仅负责主表 lotdata 的落库，不再耦合大模型大奖判断。
        大模型提取（含大奖判断 is_grand_prize）由获取数据的一方
        （GetOthersLotDyn / scrapyLotteryDataFromBapi）在获取抽奖数据后，
        通过 PrizeExtractDynDetail 入库队列异步触发，
        由消费者调用 LLM 提取后直接写库（t_lot_extra_info 的 is_grand_prize 已包含在提取结果中）。

        :param lot_data_dict: lottery_notice的响应的data
        :return:更新 返回{'mode':'update'}
                插入 返回{'mode':'insert'}
        """
        lottery_id = lot_data_dict.get("lottery_id")
        if lottery_id is None:
            raise ValueError("lot_data_dict 缺少 lottery_id，无法 upsert lotdata")
        async with self.async_session() as session:
            existing_record = await session.execute(
                select(Lotdata.lottery_id).where(Lotdata.lottery_id == lottery_id)
            )
            _exists = existing_record.scalars().first() is not None

            # 使用 process_resp_data_dict_2_lotdata 过滤掉不属于 Lotdata 的字段（如 is_grand_prize）
            lot_data_obj = self.process_resp_data_dict_2_lotdata(lot_data_dict)

            # 并发下 session.merge 的「先 SELECT 再 INSERT」会撞 PRIMARY：
            # 两个消费者同时判定不存在，后提交者收到 Duplicate entry。
            # 改用 INSERT ... ON DUPLICATE KEY UPDATE，一条语句原子完成插入 / 更新；
            # 只取显式赋值的列，created_at / updated_at 仍由数据库默认值维护。
            values = {
                column.name: lot_data_obj.__dict__[column.name]
                for column in Lotdata.__table__.columns
                if column.name in lot_data_obj.__dict__
            }
            stmt = insert(Lotdata).values(**values)
            update_values = {
                name: stmt.inserted[name]
                for name in values
                if name != "lottery_id"
            }
            if update_values:
                stmt = stmt.on_duplicate_key_update(**update_values)
            else:
                # 极端情况下只有主键：把主键更新为自身，保证语句幂等而不是抛重复键
                stmt = stmt.on_duplicate_key_update(
                    lottery_id=stmt.inserted.lottery_id
                )
            await session.execute(stmt)

            # 判断是插入还是更新（原判断写反了：存在时应为 update）
            mode = "update" if _exists else "insert"
            await session.commit()

        return {"mode": mode}

    @log_sql_retry_wrapper()
    async def is_extra_info_recently_judged(
        self, lottery_id: int, within_seconds: int = 24 * 3600
    ) -> bool:
        """检查指定 lottery_id 的大奖判断结果是否在最近 within_seconds 内已写入/更新过。

        用于大模型消费者去重：最近已判断过则跳过重复的 LLM 调用。
        """

    @log_sql_retry_wrapper()
    async def is_extra_info_exists(
        self,
        lottery_id: int,
        *,
        judge_version: int | None = None,
        input_hash: str | None = None,
    ) -> bool:
        """检查 dyndetail.t_lot_extra_info 是否已有可复用的判定结果。

        默认只判断「是否存在」；传入 ``judge_version`` / ``input_hash`` 时，
        还要求库里的版本与输入指纹一致——prompt 或输入升级后旧记录会被重判，
        而不是因为行已存在被永久跳过。
        """
        conditions = [LotExtraInfo.lottery_id == lottery_id]
        if judge_version is not None:
            conditions.append(LotExtraInfo.judge_version == judge_version)
        if input_hash is not None:
            conditions.append(LotExtraInfo.input_hash == input_hash)
        async with self.async_session() as session:
            stmt = select(LotExtraInfo.lottery_id).where(and_(*conditions)).limit(1)
            res = await session.execute(stmt)
            return res.scalars().first() is not None

    @staticmethod
    async def _upsert_extra_info(
        session,
        lottery_id: int,
        is_grand_prize: int,
        judge_version: int = 0,
        input_hash: str | None = None,
        judge_reason: str | None = None,
    ) -> None:
        """原子 upsert：将大奖判断结果（含版本/输入指纹/理由）写入 t_lot_extra_info"""
        stmt = insert(LotExtraInfo).values(
            lottery_id=lottery_id,
            is_grand_prize=is_grand_prize,
            judge_version=judge_version,
            input_hash=input_hash,
            judge_reason=judge_reason,
        )
        stmt = stmt.on_duplicate_key_update(
            is_grand_prize=stmt.inserted.is_grand_prize,
            judge_version=stmt.inserted.judge_version,
            input_hash=stmt.inserted.input_hash,
            judge_reason=stmt.inserted.judge_reason,
            updated_at=text("CURRENT_TIMESTAMP"),
        )
        await session.execute(stmt)

    @log_sql_retry_wrapper()
    async def batch_check_existing_extra_info(
        self,
        lottery_ids: list[int],
        *,
        judge_version: int | None = None,
        input_hash_by_id: dict[int, str] | None = None,
    ) -> set[int]:
        """批量查询「已有可复用判定结果」的 lottery_id 集合。

        传入 ``judge_version`` / ``input_hash_by_id`` 时按版本与输入指纹过滤，
        与 :meth:`is_extra_info_exists` 的跳过语义保持一致，供手动脚本使用。
        """
        if not lottery_ids:
            return set()
        async with self.async_session() as session:
            stmt = select(
                LotExtraInfo.lottery_id,
                LotExtraInfo.judge_version,
                LotExtraInfo.input_hash,
            ).where(LotExtraInfo.lottery_id.in_(lottery_ids))
            res = await session.execute(stmt)
            reusable: set[int] = set()
            for row in res.all():
                lottery_id, row_version, row_hash = row
                if judge_version is not None and row_version != judge_version:
                    continue
                if input_hash_by_id is not None and row_hash != (
                    input_hash_by_id.get(lottery_id)
                ):
                    continue
                reusable.add(lottery_id)
            return reusable

    @log_sql_retry_wrapper()
    async def batch_save_extra_info(self, flags: dict[int, int]) -> None:
        """批量保存附加信息到 t_lot_extra_info（key=lottery_id, value=is_grand_prize）"""
        if not flags:
            return
        async with self.async_session() as session:
            async with session.begin():
                for lottery_id, is_grand_prize in flags.items():
                    await self._upsert_extra_info(
                        session=session,
                        lottery_id=lottery_id,
                        is_grand_prize=is_grand_prize,
                    )

    @log_sql_retry_wrapper()
    async def save_extra_info(
        self,
        lottery_id: int,
        is_grand_prize: int,
        *,
        judge_version: int = 0,
        input_hash: str | None = None,
        judge_reason: str | None = None,
    ) -> None:
        """保存/更新单条附加信息到 t_lot_extra_info（原子 upsert）。

        逐条保存，便于手动回填脚本“处理完一个立即保存一个”，
        避免批量写入中途失败时丢失已判断的结果。
        ``judge_version`` / ``input_hash`` 用于入库队列的「版本/输入指纹一致才跳过」判断，
        ``judge_reason`` 保存 LLM 给出的判定理由，便于回溯。
        """
        async with self.async_session() as session:
            await self._upsert_extra_info(
                session=session,
                lottery_id=int(lottery_id),
                is_grand_prize=is_grand_prize,
                judge_version=judge_version,
                input_hash=input_hash,
                judge_reason=judge_reason,
            )
            await session.commit()

    @log_sql_retry_wrapper()
    async def get_extra_info_map(
        self, lottery_ids: list[int]
    ) -> dict[int, LotExtraInfo]:
        """批量查询 extra_info，返回 {lottery_id: LotExtraInfo}。
        与主表查询完全解耦，调用方先查 lotdata，再批量查 extra_info 自行合并。
        """
        if not lottery_ids:
            return {}
        async with self.async_session() as session:
            stmt = select(LotExtraInfo).filter(LotExtraInfo.lottery_id.in_(lottery_ids))
            res = await session.execute(stmt)
            rows = res.scalars().all()
            return {row.lottery_id: row for row in rows}

    # region 管理端抽奖数据汇总（GetLotteryDataSummary）
    # 原实现是「一条 SQL 聚合所有指标」，在 12 万行 / 205MB 的 lotdata 上每执行一次
    # 要读 200MB+（participants / lottery_result 都不在索引里，逐行回表），且无法并发。
    # 现在按「索引能否覆盖」拆成 4 条互相独立的查询，由接口层 asyncio.gather 并发：
    #   1) 总量 / 新增：idx_bt_created_at（business_type, created_at）覆盖索引；
    #   2) 未开奖 / 24h 内开奖：idx_bt_status_lottery_time 覆盖索引；
    #   3) 待抓开奖结果：只扫 status=0 且已到开奖时间的小子集（lottery_result 是 TEXT，
    #      必须回表，但不再让 12 万行陪跑）；
    #   4) 参与人数：idx_bt_participants（business_type, participants）覆盖索引。
    @log_sql_retry_wrapper()
    async def get_lottery_base_stats(
        self,
        *,
        yesterday_start: datetime.datetime,
        prev_day_start: datetime.datetime,
        today_start: datetime.datetime,
        week_start: datetime.datetime,
        month_start: datetime.datetime,
        business_types: Sequence[int],
    ) -> list[dict]:
        """按 business_type 统计总量与昨日 / 前日 / 本周 / 本月新增（覆盖索引）。"""

        def _count_if(condition):
            return func.sum(case((condition, 1), else_=0))

        stmt = (
            select(
                Lotdata.business_type.label("business_type"),
                func.count().label("total"),
                _count_if(
                    and_(
                        Lotdata.created_at >= prev_day_start,
                        Lotdata.created_at < yesterday_start,
                    )
                ).label("new_prev_day"),
                _count_if(
                    and_(
                        Lotdata.created_at >= yesterday_start,
                        Lotdata.created_at < today_start,
                    )
                ).label("new_yesterday"),
                _count_if(Lotdata.created_at >= week_start).label("new_this_week"),
                _count_if(Lotdata.created_at >= month_start).label("new_this_month"),
            )
            .where(Lotdata.business_type.in_(list(business_types)))
            .group_by(Lotdata.business_type)
            .with_hint(Lotdata, "FORCE INDEX (idx_bt_created_at)")
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [dict(row) for row in res.mappings().all()]

    @log_sql_retry_wrapper()
    async def get_lottery_live_stats(
        self, now_ts: int, business_types: Sequence[int]
    ) -> list[dict]:
        """未开奖数 / 24h 内即将开奖数（idx_bt_status_lottery_time 覆盖索引）。"""
        stmt = (
            select(
                Lotdata.business_type.label("business_type"),
                func.sum(
                    case(
                        (
                            and_(
                                Lotdata.status == 0,
                                Lotdata.lottery_time > now_ts,
                            ),
                            1,
                        ),
                        else_=0,
                    )
                ).label("not_drawn"),
                func.sum(
                    case(
                        (
                            and_(
                                Lotdata.status == 0,
                                Lotdata.lottery_time > now_ts,
                                Lotdata.lottery_time <= now_ts + 86400,
                            ),
                            1,
                        ),
                        else_=0,
                    )
                ).label("drawing_soon_24h"),
            )
            .where(Lotdata.business_type.in_(list(business_types)))
            .group_by(Lotdata.business_type)
            .with_hint(Lotdata, "FORCE INDEX (idx_bt_status_lottery_time)")
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [dict(row) for row in res.mappings().all()]

    @log_sql_retry_wrapper()
    async def get_lottery_pending_stats(
        self, now_ts: int, business_types: Sequence[int]
    ) -> list[dict]:
        """待抓开奖结果积压：只扫 status=0 且已到开奖时间的行。"""
        stmt = (
            select(
                Lotdata.business_type.label("business_type"),
                func.count().label("pending_result"),
            )
            .where(
                Lotdata.business_type.in_(list(business_types)),
                Lotdata.status == 0,
                Lotdata.lottery_time <= now_ts,
                Lotdata.lottery_result.is_(None),
            )
            .group_by(Lotdata.business_type)
            .with_hint(Lotdata, "FORCE INDEX (idx_bt_status_lottery_time)")
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [dict(row) for row in res.mappings().all()]

    @log_sql_retry_wrapper()
    async def get_lottery_participants_stats(
        self, business_types: Sequence[int]
    ) -> list[dict]:
        """参与人数分布（idx_bt_participants 覆盖索引，index-only）。"""
        stmt = (
            select(
                Lotdata.business_type.label("business_type"),
                func.sum(func.coalesce(Lotdata.participants, 0)).label(
                    "participants_total"
                ),
                func.max(Lotdata.participants).label("participants_max"),
                func.avg(Lotdata.participants).label("participants_avg"),
            )
            .where(Lotdata.business_type.in_(list(business_types)))
            .group_by(Lotdata.business_type)
            .with_hint(Lotdata, "FORCE INDEX (idx_bt_participants)")
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [dict(row) for row in res.mappings().all()]

    @log_sql_retry_wrapper()
    async def get_lottery_grand_prize_stats(self) -> dict[int, int]:
        """按 business_type 统计大奖数量（JOIN t_lot_extra_info 且 is_grand_prize=1）。"""
        stmt = (
            select(Lotdata.business_type, func.count())
            .join(LotExtraInfo, LotExtraInfo.lottery_id == Lotdata.lottery_id)
            .where(LotExtraInfo.is_grand_prize == 1)
            .group_by(Lotdata.business_type)
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return {int(row[0]): int(row[1]) for row in res.all()}

    @log_sql_retry_wrapper()
    async def get_lottery_latest_created_at(self) -> datetime.datetime | None:
        """全表最新的收录时间，用于判断爬虫是否还在写入数据。"""
        async with self.async_session() as session:
            res = await session.execute(select(func.max(Lotdata.created_at)))
            return res.scalar()

    @log_sql_retry_wrapper()
    async def get_lottery_daily_new_trend(
        self, start_dt: datetime.datetime
    ) -> list[tuple[str, int, int]]:
        """近 N 天每日新增趋势：返回 (日期字符串 YYYY-MM-DD, business_type, 数量)。"""
        day_expr = func.date_format(Lotdata.created_at, "%Y-%m-%d")
        stmt = (
            select(day_expr.label("d"), Lotdata.business_type, func.count())
            # business_type 允许为 NULL（历史数据 / 未归类数据）；这里跳过，
            # 否则 int(None) 会让整条趋势查询失败（上层只能整段降级为 0）。
            .where(
                Lotdata.created_at >= start_dt,
                Lotdata.business_type.is_not(None),
            )
            .group_by(day_expr, Lotdata.business_type)
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [
                (str(row[0]), int(row[1]), int(row[2]))
                for row in res.all()
                if row[1] is not None
            ]

    @log_sql_retry_wrapper()
    async def get_lottery_daily_draw_trend(
        self, start_ts: int, end_ts: int
    ) -> list[tuple[str, int, int]]:
        """未来 N 天每日开奖趋势：返回 (日期字符串 YYYY-MM-DD, business_type, 数量)。

        口径：`lottery_time` 落在 [start_ts, end_ts) 的记录，按开奖时间所在自然日分组。
        窗口是「今天起往后 N 天」，未来日期的行还没开奖（status=UNFINISHED），
        因此不按 `status=FINISHED` 过滤，统计的是**按开奖时间的排期场次**（含今天已开奖 /
        待开奖），仅排除已取消 / 已删除的记录。`lottery_time` 有独立索引，只扫窗口内的行。
        """
        day_expr = func.date_format(
            func.from_unixtime(Lotdata.lottery_time), "%Y-%m-%d"
        )
        stmt = (
            select(day_expr.label("d"), Lotdata.business_type, func.count())
            .where(
                Lotdata.status.in_(
                    (
                        int(BiliLotDataStatusEnum.UNFINISHED),
                        int(BiliLotDataStatusEnum.FINISHED),
                    )
                ),
                Lotdata.lottery_time >= start_ts,
                Lotdata.lottery_time < end_ts,
            )
            .group_by(day_expr, Lotdata.business_type)
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [(str(row[0]), int(row[1]), int(row[2])) for row in res.all()]

    @log_sql_retry_wrapper()
    async def get_upcoming_lottery(
        self,
        now_ts: int,
        limit: int = 8,
        within_hours: int = 24,
        offset: int = 0,
        business_types: Sequence[int] | None = None,
    ) -> tuple[Sequence[Lotdata], int]:
        """按开奖时间升序分页取「还没到开奖时间且 within_hours 小时内即将开奖」的抽奖行。

        2.67.0：返回完整 ORM 行（不再只挑 6 列，卡片 raw 由此直接映射）+ 窗口内总数，
        供 `GetUpcomingLottery` 分页接口一次拿到「本页数据 + total」，与普通抽奖列表
        的分页范式一致（count + 分页查询，均在窗口条件内）。

        Args:
            now_ts: 当前 Unix 秒（窗口起点）。
            limit: 本页条数。
            within_hours: 开奖时间窗口（小时）。
            offset: 跳过的条数（= (page_num - 1) * page_size）。
            business_types: 业务类型过滤（1/10/12…），None = 全部类型。

        Returns:
            `(本页 ORM 行, 窗口内总条数)`。
        """
        deadline_ts = now_ts + within_hours * 3600
        conditions = [
            Lotdata.status == 0,
            Lotdata.lottery_time > now_ts,
            Lotdata.lottery_time <= deadline_ts,
        ]
        if business_types:
            conditions.append(Lotdata.business_type.in_(list(business_types)))
        where_clause = and_(*conditions)
        async with self.async_session() as session:
            total = (
                await session.execute(
                    select(func.count()).select_from(Lotdata).where(where_clause)
                )
            ).scalar_one()
            res = await session.execute(
                select(Lotdata)
                .where(where_clause)
                .order_by(Lotdata.lottery_time.asc())
                .offset(offset)
                .limit(limit)
            )
            return list(res.scalars().all()), int(total)

    # endregion

    # endregion
    @log_sql_retry_wrapper()
    async def get_all_lot_not_drawn(self) -> Sequence[Lotdata]:
        """
        查询所有未开奖的 Lotdata 数据，并加载关联的 Bilidyndetail 数据。
        :return:
        """
        async with self.async_session() as session:
            stmt = (
                select(Lotdata)
                .options(
                    selectinload(Lotdata.bilidyndetail),
                    selectinload(Lotdata.article_pub_record),
                )
                .where(
                    and_(
                        Lotdata.lottery_result.is_(None),
                        Lotdata.status != -1,
                        Lotdata.lottery_time <= func.unix_timestamp(),
                    )
                )
                .order_by(Lotdata.lottery_id)
            )
            result = await session.execute(stmt)
            return result.unique().scalars().all()

    @log_sql_retry_wrapper()
    async def update_lot_detail(self, *, lottery_id: str | int, **kwargs):
        async with self.async_session() as session:
            stmt = (
                update(Lotdata).where(Lotdata.lottery_id == lottery_id).values(**kwargs)
            )
            await session.execute(stmt)
            await session.commit()
            return True

    @log_sql_retry_wrapper()
    async def get_all_lot_with_no_business_id(self) -> Sequence[Lotdata]:
        """
        查询所有没有加载好数据的 Lotdata ，并加载关联的 Bilidyndetail 数据。
        :return:
        """
        async with self.async_session() as session:
            stmt = (
                select(Lotdata)
                .options(selectinload(Lotdata.bilidyndetail))
                .where(
                    and_(
                        Lotdata.business_id.is_(None),
                        Lotdata.bilidyndetail.any(Bilidyndetail.rid.is_not(None)),
                    )
                )
                .order_by(Lotdata.lottery_id)
            )
            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def get_all_lottery_result_rank(
        self,
        start_ts: int | None = None,
        end_ts: int | None = None,
        business_type: Literal[1, 10, 12, 0] | None = None,
        rank_type: (BiliLotStatisticRankTypeEnum) = BiliLotStatisticRankTypeEnum.total,
    ) -> list[tuple[int, int]]:
        async with self.async_session() as session:
            if rank_type == BiliLotStatisticRankTypeEnum.total:
                query = text(
                    f"""SELECT uid, 
COUNT(*) AS atari_count
FROM (SELECT jt.uid FROM 
lotData,
JSON_TABLE(lotData.lottery_result, '$.first_prize_result[*]' 
COLUMNS (
uid BIGINT PATH '$.uid'
)
) AS jt
WHERE 
JSON_VALID(lotData.lottery_result)
{"AND lotData.business_type = :business_type" if business_type else ""}
{"AND lotData.lottery_time >= :start_ts" if start_ts else ""}
{"AND lotData.lottery_time <= :end_ts" if end_ts else ""}
UNION ALL

SELECT 
jt.uid
FROM 
lotData,
JSON_TABLE(lotData.lottery_result, '$.second_prize_result[*]' 
COLUMNS (
uid BIGINT PATH '$.uid'
)
) AS jt
WHERE 
JSON_VALID(lotData.lottery_result)
{"AND lotData.business_type = :business_type" if business_type else ""}
{"AND lotData.lottery_time >= :start_ts" if start_ts else ""}
{"AND lotData.lottery_time <= :end_ts" if end_ts else ""}
UNION ALL

SELECT 
jt.uid
FROM 
lotData,
JSON_TABLE(lotData.lottery_result, '$.third_prize_result[*]' 
COLUMNS (
uid BIGINT PATH '$.uid'
)
) AS jt
WHERE 
JSON_VALID(lotData.lottery_result)
{"AND lotData.business_type = :business_type" if business_type else ""}
{"AND lotData.lottery_time >= :start_ts" if start_ts else ""}
{"AND lotData.lottery_time <= :end_ts" if end_ts else ""}
) AS combined_uids
WHERE uid IS NOT NULL
GROUP BY uid
ORDER BY atari_count DESC,uid DESC;
                    """
                )
                result = await session.execute(
                    query,
                    {
                        "business_type": business_type,
                        "start_ts": start_ts,
                        "end_ts": end_ts,
                    },
                )
                return [(row.uid, row.atari_count) for row in result]
            else:
                prize_key = f"{rank_type.value}_prize_result"
                query = text(
                    f"""
SELECT
	jt.uid,
	COUNT(*) as atari_count
FROM
	lotData,
	JSON_TABLE(
		JSON_EXTRACT(
			lottery_result, '$.{prize_key}'
		),
		'$[*]' COLUMNS(uid BIGINT PATH '$.uid')
	) AS jt
WHERE
	JSON_VALID(lottery_result)
	{"AND business_type = :business_type" if business_type else ""}
	{"AND lotData.lottery_time >= :start_ts" if start_ts else ""}
    {"AND lotData.lottery_time <= :end_ts" if end_ts else ""}
GROUP BY
	jt.uid
ORDER BY
	atari_count DESC,
	jt.uid DESC;
                    """
                )
                result = await session.execute(
                    query,
                    {
                        "business_type": business_type,
                        "start_ts": start_ts,
                        "end_ts": end_ts,
                    },
                )

                return [(row.uid, row.atari_count) for row in result]

    @log_sql_retry_wrapper()
    async def get_lottery_result(
        self,
        uid: int | str,
        start_ts: int = 0,
        end_ts: int = 0,
        business_type: Literal[1, 10, 12, 0] | None = None,
        rank_type: Optional[BiliLotStatisticRankTypeEnum] = None,
        offset: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> tuple[Sequence[Lotdata], int]:

        # 使用async with语句创建一个异步的session
        async with self.async_session() as session:
            # 将uid转换为整数
            uid_int = int(uid)

            # 创建一个查询Lotdata表的查询对象
            query = select(Lotdata)
            # 创建一个查询Lotdata表记录总数的查询对象
            count_query = select(func.count()).select_from(Lotdata)
            # 如果rank_type存在且不等于total
            if rank_type and rank_type != BiliLotStatisticRankTypeEnum.total:
                # 获取prize_key
                prize_key = f"{rank_type.value}_prize_result"
                # 获取json_path
                json_path = text(f"'$.{prize_key}[*].uid'")
                # 创建条件
                condition = func.json_contains(
                    func.json_extract(Lotdata.lottery_result, json_path),
                    func.cast(uid_int, JSON),
                )
                # 将条件添加到查询对象中
                query = query.where(condition)
                # 将条件添加到查询记录总数的查询对象中
                count_query = count_query.where(condition)
            else:
                # 创建一个空的conditions列表
                conditions = []
                # 遍历prize
                for prize in ["first", "second", "third"]:
                    # 获取json_path
                    json_path = text(f"'$.{prize}_prize_result[*].uid'")
                    # 创建条件
                    conditions.append(
                        func.json_contains(
                            func.json_extract(Lotdata.lottery_result, json_path),
                            func.cast(uid_int, JSON),
                        )
                    )
                # 将条件添加到查询对象中
                query = query.where(or_(*conditions))
                # 将条件添加到查询记录总数的查询对象中
                count_query = count_query.where(or_(*conditions))
            # 如果business_type存在
            if business_type:
                # 将business_type添加到查询对象中
                query = query.where(Lotdata.business_type == business_type)
                # 将business_type添加到查询记录总数的查询对象中
                count_query = count_query.where(Lotdata.business_type == business_type)
            if start_ts:
                # 将start_ts添加到查询对象中
                query = query.where(Lotdata.lottery_time >= start_ts)
                # 将start_ts添加到查询记录总数的查询对象中
                count_query = count_query.where(Lotdata.lottery_time >= start_ts)
            if end_ts:
                # 将end_ts添加到查询对象中
                query = query.where(Lotdata.lottery_time <= end_ts)
                # 将end_ts添加到查询记录总数的查询对象中
                count_query = count_query.where(Lotdata.lottery_time <= end_ts)

            # 执行查询记录总数的查询对象
            total_result = await session.execute(count_query)
            # 获取记录总数
            total = total_result.scalar()

            # 将查询对象按照lottery_id降序排列
            query = query.order_by(Lotdata.lottery_id.desc())
            # 如果offset和limit存在
            if offset is not None and limit is not None:
                # 将offset和limit添加到查询对象中
                query = query.offset(offset).limit(limit)

            # 执行查询对象
            results = await session.execute(query)
            # 返回查询结果和记录总数
            return results.scalars().all(), total

    @log_sql_retry_wrapper()
    async def get_all_bili_user_info(self) -> list[BiliUserInfoSimple]:
        async with self.async_session() as session:
            query = text(
                """
                         WITH all_results AS (SELECT jt.uid,
                                                     jt.name,
                                                     jt.face,
                                                     lotdata.lottery_id,
                                                     ROW_NUMBER() OVER (
				PARTITION BY
					jt.uid
				ORDER BY
					lotdata.lottery_id DESC
			) AS rn
                                              FROM lotData,
                                                   JSON_TABLE(
                                                           lotData.lottery_result,
                                                           '$.first_prize_result[*]' COLUMNS (
					uid BIGINT PATH '$.uid', `name` TEXT PATH '$.name',
					face TEXT PATH '$.face'
				)
                                                   ) AS jt
                                              WHERE JSON_VALID(lotData.lottery_result)
                                              UNION ALL
                                              SELECT jt.uid,
                                                     jt.name,
                                                     jt.face,
                                                     lotdata.lottery_id,
                                                     ROW_NUMBER() OVER (
				PARTITION BY
					jt.uid
				ORDER BY
					lotdata.lottery_id DESC
			) AS rn
                                              FROM lotData,
                                                   JSON_TABLE(
                                                           lotData.lottery_result,
                                                           '$.second_prize_result[*]' COLUMNS (
					uid BIGINT PATH '$.uid', `name` TEXT PATH '$.name',
					face TEXT PATH '$.face'
				)
                                                   ) AS jt
                                              WHERE JSON_VALID(lotData.lottery_result)
                                              UNION ALL
                                              SELECT jt.uid,
                                                     jt.name,
                                                     jt.face,
                                                     lotdata.lottery_id,
                                                     ROW_NUMBER() OVER (
				PARTITION BY
					jt.uid
				ORDER BY
					lotdata.lottery_id DESC
			) AS rn
                                              FROM lotData,
                                                   JSON_TABLE(
                                                           lotData.lottery_result,
                                                           '$.third_prize_result[*]' COLUMNS (
					uid BIGINT PATH '$.uid', `name` TEXT PATH '$.name',
					face TEXT PATH '$.face'
				)
                                                   ) AS jt
                                              WHERE JSON_VALID(lottery_result)),
                              ranked_results AS (SELECT uid,
                                                        name,
                                                        face,
                                                        ROW_NUMBER() OVER (
				PARTITION BY
					uid
				ORDER BY
					lottery_id DESC
			) AS rn
                                                 FROM all_results)
                         SELECT uid,
                                name,
                                face
                         FROM ranked_results
                         WHERE rn = 1
                         ORDER BY uid
                         """
            )
            # 执行查询
            result = await session.execute(query)

            # 获取结果
            rows = [
                BiliUserInfoSimple(uid=str(row.uid), name=row.name, face=row.face)
                for row in result
            ]
            # 如果没有更多数据返回空列表
            if not rows:
                return []
            # 返回当前批次的数据以及下一个批次的起点
            return rows  # 返回当前批次的数据和最后一个uid作为下次查询的起点

    @log_sql_retry_wrapper()
    async def query_all_lottery_data(self) -> Sequence[Lotdata]:
        async with self.async_session() as session:
            stmt = select(Lotdata)
            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def get_all_lot_before_lottery_time(self) -> Sequence[Lotdata]:
        async with self.async_session() as session:
            stmt = select(Lotdata).filter(
                and_(Lotdata.lottery_time > int(time.time()), Lotdata.status == 0)
            )
            result = await session.execute(stmt)
            return result.scalars().all()

    @log_sql_retry_wrapper()
    async def get_article_pub_record_round_id(self) -> int | None:
        async with self.async_session() as session:
            stmt = (
                select(ArticlePubRecord.round_id)
                .order_by(ArticlePubRecord.round_id.desc())
                .limit(1)
            )
            result = await session.execute(stmt)
            if row := result.one_or_none():
                return row.round_id
            return None

    @log_sql_retry_wrapper()
    async def upsert_article_pub_record(self, round_id: int, *business_ids):
        async with self.async_session() as session:
            stmt = insert(ArticlePubRecord).values(
                [
                    {"round_id": round_id, "lot_data_business_id": x}
                    for x in business_ids
                ]
            )
            stmt.on_duplicate_key_update(round_id=round_id)
            await session.execute(stmt)
            await session.commit()

    @log_sql_retry_wrapper()
    async def delete_dyn_detail_by_dyn_ids(self, id_list: list[int]):
        async with self.async_session() as session:
            await session.execute(
                delete(Bilidyndetail).where(Bilidyndetail.dynamic_id_int.in_(id_list))
            )
            await session.commit()

    @log_sql_retry_wrapper()
    async def delete_dyn_detail_by_dyn_rids(self, rid_list: list[str | int]):
        if not rid_list:
            return
        chunk_size = 100
        successful_chunks = 0
        failed_chunks = 0

        for i in range(0, len(rid_list), chunk_size):
            chunk = rid_list[i : i + chunk_size]

            # 对每个分块单独应用重试机制
            @log_sql_retry_wrapper()
            async def process_chunk(chunk_data):
                async with self.async_session() as session:
                    try:
                        # 执行数据库操作
                        stmt = delete(Bilidyndetail).where(
                            Bilidyndetail.rid.in_(chunk_data)
                        )
                        await session.execute(stmt)
                        await session.commit()
                        return len(chunk_data)
                    except Exception as e:
                        await session.rollback()
                        raise

            processed_count = await process_chunk(chunk)
            successful_chunks += 1
            self.log.debug(
                f"成功处理分块 {successful_chunks}，包含 {processed_count} 条记录"
            )

        self.log.info(
            f"分块操作完成: 成功 {successful_chunks} 个分块, 失败 {failed_chunks} 个分块"
        )

    def gen_bai(self, lottery_result, single_lottery_result_data, lot_rank: int):
        bili_atari_info = BiliAtariInfo(
            mid=single_lottery_result_data.get("uid"),
            hongbao_money=single_lottery_result_data.get("hongbao_money"),
            atari_lot_id=lottery_result.lottery_id,
            atari_lot_rank=lot_rank,
            atari_lot_type=lottery_result.business_type,
            atari_timestamp=datetime.datetime.fromtimestamp(
                lottery_result.lottery_time
            ),
        )
        bili_atari_info.bili_user_info = BiliUserInfo(
            uid=single_lottery_result_data.get("uid"),
            name=single_lottery_result_data.get("name"),
            face=single_lottery_result_data.get("face"),
        )
        return bili_atari_info

    @log_sql_retry_wrapper()
    async def sync_all_lottery_result_2_bili_user_info(
        self, *, lottery_id: int | None = None
    ):
        """
        同步所有抽奖结果到数据库的用户信息表
        :param lottery_id: 抽奖id  如果为None则同步所有抽奖结果
        :return:
        """
        where_clause = []
        if lottery_id:
            where_clause.append(Lotdata.lottery_id == lottery_id)
        else:
            where_clause.append(Lotdata.lottery_result.isnot(None))
        async with self.async_session() as session:
            stmt = select(
                func.JSON_EXTRACT(Lotdata.lottery_result, "$").label("lottery_result"),
                Lotdata.lottery_id,
                Lotdata.business_type,
                Lotdata.lottery_time,
            ).where(*where_clause)
            result = await session.execute(stmt)
            all_lottery_result = result.all()
            bili_atari_info_list = []

            for x in all_lottery_result:
                lottery_result = json.loads(x.lottery_result)
                for y in lottery_result.get("first_prize_result", []):
                    bai = self.gen_bai(x, y, AtariLotRankEnum.first_prize.value)
                    bili_atari_info_list.append(bai)
                for y in lottery_result.get("second_prize_result", []):
                    bai = self.gen_bai(x, y, AtariLotRankEnum.second_prize.value)
                    bili_atari_info_list.append(bai)
                for y in lottery_result.get("third_prize_result", []):
                    bai = self.gen_bai(x, y, AtariLotRankEnum.third_prize.value)
                    bili_atari_info_list.append(bai)
        self.log.debug(
            f"sync_all_lottery_result_2_bili_user_info: {len(bili_atari_info_list)}"
        )
        await lottery_data_statistic_sql_helper.insert_lot_prize_count_bulk(
            bili_atari_info_list=bili_atari_info_list
        )


grpc_sql_helper = SQLHelper()

if __name__ == "__main__":

    async def _test_get_all_lot_not_drawn():
        res = await grpc_sql_helper.get_all_lot_not_drawn()
        print(res)

    async def _test_query_official_lottery_by_timelimit_page_offset():
        res = await grpc_sql_helper.query_official_lottery_by_timelimit_page_offset(
            page_number=1, page_size=10
        )
        print(res)

    async def _test_query_dynData_by_date():
        res = await grpc_sql_helper.query_dynData_by_date([1736309461, 1736409461])
        print(res)

    async def _test_get_lottery_result():
        res = await grpc_sql_helper.get_lottery_result(uid=4237378)
        print(res)

    asyncio.run(_test_get_lottery_result())
