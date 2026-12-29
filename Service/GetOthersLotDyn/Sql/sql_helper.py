from bili_common.models import StrEnumAutoDoc
import ast
import asyncio
import json
import time
from dataclasses import dataclass
from datetime import datetime
from typing import List, Sequence, Optional, Tuple

from pydantic import BaseModel

from Service.MQ.base.MQClient.BiliLotDataPublisher import BiliLotDataPublisher
from sqlalchemy import (
    BigInteger,
    Row,
    select,
    and_,
    func,
    text,
    or_,
    exists,
    case,
    column,
    literal_column,
    table,
)
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import load_only
from CONFIG import CONFIG
from Utils.通用.dynamic_id_caculate import ts_2_fake_dynamic_id
from Models.lottery_database.bili.LotteryDataModels import OfficialLotType
from Service.GetOthersLotDyn.Sql.models import (
    TLotmaininfo,
    TLotuserinfo,
    TLotdyninfo,
    TLotdyninfoRaw,
    TLotuserspaceresp,
    TRiddynid,
    TLotExtraInfo,
)
from Utils.通用.Common import log_sql_retry_wrapper
from Utils.redisTool.RedisManager import RedisManagerBase
from dao.base.sqlHelperBase import SqlHelperBase


@dataclass(frozen=True, slots=True)
class LatestLotDynamic:
    """``t_lotdyninfo`` 中按最新发布时间取到的一条动态。

    Attributes:
        dynamic_id: 动态 id（``t_lotdyninfo.dynId``）。
        pub_time: 发布时间（秒级 int 时间戳，0 = 未知）。
        rid: ``t_riddynid`` 映射到的 rid；无映射时为 0，需要调用方反查。
    """

    dynamic_id: int
    pub_time: int = 0
    rid: int = 0


class TargetUserItem(BaseModel):
    """Redis 中存储的每个目标用户信息"""

    uid: int
    uname: str = ""  # 用户名
    last_dyn_pub_ts: int = 0  # 最后一条抽奖动态发布时间(Unix)
    last_dyn_pub_datetime: datetime | None = None  # 最后一条抽奖动态发布时间(人类可读)
    last_round_lot_count: int = 0  # 最后一轮有效抽奖次数
    last_round_total_count: int = 0  # 最后一轮总动态数
    # 连续多少轮「本轮抓到 0 条动态」：首轮 total==0 视为新用户 / 抓取失败并豁免，
    # 连续多轮 0 才按 GetOthersLotDynConfig.zero_output_cull_rounds 剔除
    zero_output_rounds: int = 0
    # 入池时间（Unix 秒）：旧 Redis JSON 没有该字段，由 _enrich_user_info 首次回填
    added_ts: int = 0
    # ===== 新鲜度产出（剔除 / 裁剪的主口径）=====
    # 上一轮该用户贡献的「首次入库原动态数」与重复率（dup_ratio = 1 - new/total）
    new_orig_count: int = 0
    dup_ratio: float = 0.0
    # 连续多少轮 new_orig=0 / dup_ratio 过高（连续到阈值即下线）
    zero_new_orig_rounds: int = 0
    high_dup_rounds: int = 0
    # 已废弃：历史版本按 up_uid 直接入池的「抽奖发布者」标记；源池只收转发用户，
    # 存量 True 条目会在下一轮剔除阶段清理，新入池用户恒为 False。
    # 字段保留仅为兼容旧 Redis JSON 反序列化。
    is_lot_up: bool = False


class LotUserFetchStat(BaseModel):
    """单个用户的空间动态抓取命中统计

    total：窗口内抓到的、原动态在 t_lotdyninfo 中的转发动态数
    lot：其中原动态被判定为抽奖的数量
    new_orig / total_orig：窗口内去重原动态中「首次入库」的数量与总数
    """

    uid: int
    total: int = 0
    lot: int = 0
    total_orig: int = 0
    new_orig: int = 0

    @property
    def dup_ratio(self) -> float:
        """重复率：库里已存在的原动态占比（0~1，无可统计动态时为 0）"""
        if self.total_orig <= 0:
            return 0.0
        return max(0.0, 1.0 - self.new_orig / self.total_orig)


class RoundNoveltyStat(BaseModel):
    """单轮「新增原动态 / 重复率 / 发布→收录滞后」聚合指标"""

    lot_round_id: int
    total_orig: int = 0
    new_orig: int = 0
    distinct_up: int = 0
    avg_lag_hours: float = 0.0

    @property
    def dup_ratio(self) -> float:
        if self.total_orig <= 0:
            return 0.0
        return max(0.0, 1.0 - self.new_orig / self.total_orig)


class GetOtherLotRedisManager(RedisManagerBase):
    class RedisMap(StrEnumAutoDoc):
        target_uid_list = "get_other_lot_redis_manager:target_uid_list"
        get_dyn_ts = "get_other_lot_redis_manager:get_dyn_ts"
        # MQ 消费者未处理完的 dynamic_id，下一轮补偿重投，避免 extra_info 永久丢失
        pending_extra_refs = "get_other_lot_redis_manager:pending_extra_refs"

    def __init__(self):
        super().__init__(
            host=CONFIG.database.getOtherLotRedis.host,
            port=CONFIG.database.getOtherLotRedis.port,
            db=CONFIG.database.getOtherLotRedis.db,
        )

    async def set_target_uid_list(self, uid_list: list[TargetUserItem]):
        """保存用户列表，序列化为 JSON"""
        await self._set(
            self.RedisMap.target_uid_list.value,
            json.dumps([item.model_dump(mode="json") for item in uid_list]),
        )

    async def get_target_uid_list(self) -> list[TargetUserItem]:
        """获取用户列表，自动兼容旧版 List[int|str] 和旧版 dict 格式并迁移"""
        val = await self._get(self.RedisMap.target_uid_list.value)
        if not val:
            return []

        data = json.loads(val)
        if not data:
            return []

        first = data[0]
        if isinstance(first, dict):
            # 旧版 dict 或新版 TargetUserItem 的 dict 格式，统一用 model_validate
            return [TargetUserItem.model_validate(item) for item in data]

        # 最旧版 List[int|str] 格式，自动迁移
        return [TargetUserItem(uid=int(uid)) for uid in data]

    async def get_target_uid_set(self) -> set[int]:
        """便捷方法：直接获取 uid 集合"""
        return {item.uid for item in await self.get_target_uid_list()}

    async def get_get_dyn_ts(self) -> int:
        get_dyn_ts = await self._get(self.RedisMap.get_dyn_ts.value)
        return int(get_dyn_ts if get_dyn_ts else 0)

    async def set_get_dyn_ts(self, get_dyn_ts: int):
        await self._set(self.RedisMap.get_dyn_ts.value, get_dyn_ts)

    async def get_pending_extra_refs(self) -> list[int]:
        """读取上一轮 MQ 未处理完、待补偿重投的 dynamic_id"""
        val = await self._get(self.RedisMap.pending_extra_refs.value)
        if not val:
            return []
        return [int(x) for x in json.loads(val)]

    async def set_pending_extra_refs(self, dyn_ids: list[int]) -> None:
        """保存本轮回调未成功的 dynamic_id（空列表也要写，用于覆盖上一轮的残留）"""
        await self._set(
            self.RedisMap.pending_extra_refs.value,
            json.dumps([int(x) for x in dyn_ids]),
        )


class __SqlHelper(SqlHelperBase):
    """
    爬虫用获取其他抽奖数据库操作类
    使用独立的爬虫连接池，限制并发
    """

    def __init__(self, mysql_db_url: str | None = None):
        if mysql_db_url is None:
            mysql_db_url = CONFIG.database.MYSQL.get_other_lot_URI
        super().__init__(mysql_db_url=mysql_db_url)
        self.add_dyn_info_lock = asyncio.Lock()

    @log_sql_retry_wrapper()
    async def get_latest_lot_dyn_candidates(
        self, limit: int = 5
    ) -> tuple[LatestLotDynamic, ...]:
        """取 ``t_lotdyninfo`` 最新发布时间的若干条动态，并附带 rid 映射。

        排序按 ``pubTime DESC, dynId DESC``；同时查 ``t_riddynid`` 做 dynamic_id→rid
        映射（无映射的条目 rid=0，由调用方回退 gRPC 反查）。全部转成值对象返回，
        不泄漏 ORM 实体。
        """
        limit = max(1, int(limit))
        async with self.async_session() as session:
            stmt = (
                select(TLotdyninfo.dynId, TLotdyninfo.pubTime)
                .where(TLotdyninfo.dynId > 0)
                .order_by(TLotdyninfo.pubTime.desc(), TLotdyninfo.dynId.desc())
                .limit(limit)
            )
            rows = (await session.execute(stmt)).all()
            if not rows:
                return ()
            dyn_ids = [int(row[0]) for row in rows if row[0] is not None]
            rid_map: dict[int, int] = {}
            if dyn_ids:
                map_rows = (
                    await session.execute(
                        select(TRiddynid.dynamic_id, TRiddynid.rid).where(
                            TRiddynid.dynamic_id.in_(dyn_ids)
                        )
                    )
                ).all()
                for dynamic_id, rid in map_rows:
                    if dynamic_id is not None and rid is not None:
                        rid_map[int(dynamic_id)] = int(rid)
        candidates: list[LatestLotDynamic] = []
        for dynamic_id, pub_time in rows:
            if dynamic_id is None:
                continue
            if isinstance(pub_time, datetime):
                pub_ts = int(pub_time.timestamp())
            else:
                pub_ts = int(pub_time or 0)
            did = int(dynamic_id)
            candidates.append(
                LatestLotDynamic(
                    dynamic_id=did,
                    pub_time=pub_ts,
                    rid=rid_map.get(did, 0),
                )
            )
        return tuple(candidates)

    @log_sql_retry_wrapper()
    async def getDynIdByRidType(self, rid: int, dynamic_type: int) -> int | None:
        async with self.async_session() as session:
            sql = (
                select(TRiddynid.dynamic_id)
                .filter(
                    and_(TRiddynid.rid == rid, TRiddynid.dynamic_type == dynamic_type)
                )
                .limit(1)
            )
            res = await session.execute(sql)
            ret = res.scalars().first()
            return ret if ret else 0

    @log_sql_retry_wrapper()
    async def setDynIdByRidType(self, dynamic_id: int, rid: int, dynamic_type: int):
        async with self.async_session() as session:
            await session.merge(
                TRiddynid(
                    dynamic_id=int(dynamic_id),
                    rid=int(rid),
                    dynamic_type=int(dynamic_type),
                )
            )
            await session.commit()

    # region 获取抽奖轮次信息相关
    @log_sql_retry_wrapper()
    async def getLatestFinishedRound(self) -> TLotmaininfo | None:
        async with self.async_session() as session:
            sql = (
                select(TLotmaininfo)
                .where(TLotmaininfo.isRoundFinished == 1)
                .order_by(TLotmaininfo.lotRound_id.desc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret: TLotmaininfo = res.scalars().first()
            return ret

    @log_sql_retry_wrapper()
    async def getLatestRound(self) -> TLotmaininfo | None:
        async with self.async_session() as session:
            sql = (
                select(TLotmaininfo).order_by(TLotmaininfo.lotRound_id.desc()).limit(1)
            )
            res = await session.execute(sql)
            ret: TLotmaininfo = res.scalars().first()
            return ret

    @log_sql_retry_wrapper()
    async def addLotMainInfo(self, LotMainInfo: TLotmaininfo):
        async with self.async_session() as session:
            async with session.begin():
                sql = (
                    select(TLotmaininfo)
                    .filter(TLotmaininfo.lotRound_id == LotMainInfo.lotRound_id)
                    .limit(1)
                )
                res = await session.execute(sql)
                ret: TLotmaininfo = res.scalars().first()
                if ret:
                    ret.lotNum = LotMainInfo.lotNum
                    ret.allNum = LotMainInfo.allNum
                    ret.uselessNum = LotMainInfo.uselessNum
                    ret.newOrigNum = LotMainInfo.newOrigNum
                    ret.dupRatio = LotMainInfo.dupRatio
                    ret.avgLagHours = LotMainInfo.avgLagHours
                    ret.isRoundFinished = LotMainInfo.isRoundFinished
                    await session.flush()
                else:
                    session.add(LotMainInfo)
                    await session.flush()

    # endregion

    # region 抽奖动态相关
    @log_sql_retry_wrapper()
    async def getAllDynInfo(self) -> Sequence[TLotdyninfo]:
        async with self.async_session() as session:
            sql = select(TLotdyninfo).order_by(TLotdyninfo.dynId.desc())
            res = await session.execute(sql)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getAllDynByLotRound(self, LotRound_id: int) -> Sequence[TLotdyninfo]:
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(TLotdyninfo.dynLotRound_id == LotRound_id)
                .order_by(TLotdyninfo.dynId.desc())
            )
            res = await session.execute(sql)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getAllLotDynByTimeLimit(self, time_limit: int = 20 * 3600 * 24):
        target_dyn_id = ts_2_fake_dynamic_id(int(time.time()) - time_limit)
        stmt = select(TLotdyninfo).filter(
            and_(self._is_lot_condition(), TLotdyninfo.dynId >= target_dyn_id)
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getAllLotDynByInsertTime(
        self, time_limit: int = 20 * 3600 * 24
    ) -> Sequence[TLotdyninfo]:
        """按插入时间(created_at)过滤抽奖动态，替代按dynId过滤"""
        cutoff_time = datetime.fromtimestamp(int(time.time()) - time_limit)
        stmt = (
            select(TLotdyninfo)
            .filter(
                and_(
                    self._is_lot_condition(),
                    TLotdyninfo.created_at >= cutoff_time,
                )
            )
            .order_by(TLotdyninfo.pubTime.desc())
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getAllLotDynByInsertTimeRange(
        self,
        created_at_start: int | None = None,
        created_at_end: int | None = None,
        pub_time_start: int | None = None,
        pub_time_end: int | None = None,
    ) -> Tuple[List[TLotdyninfo], dict[int, TLotExtraInfo]]:
        """按收录时间(created_at)和发布时间(pubTime)范围过滤抽奖动态，
        并通过 LEFT JOIN 一次查询附带 t_lot_extra_info。

        :param created_at_start: 收录起始时间（Unix 秒），None 表示不限制下界
        :param created_at_end: 收录结束时间（Unix 秒），None 表示不限制上界
        :param pub_time_start: 发布起始时间（Unix 秒），None 表示不限制下界
        :param pub_time_end: 发布结束时间（Unix 秒），None 表示不限制上界
        :return: (items, extra_map) — extra_map 以 dynId(=ref_id) 为键
        """
        conditions = [self._is_lot_condition()]
        if created_at_start is not None:
            conditions.append(
                TLotdyninfo.created_at >= datetime.fromtimestamp(created_at_start)
            )
        if created_at_end is not None:
            conditions.append(
                TLotdyninfo.created_at <= datetime.fromtimestamp(created_at_end)
            )
        if pub_time_start is not None:
            conditions.append(
                TLotdyninfo.pubTime >= datetime.fromtimestamp(pub_time_start)
            )
        if pub_time_end is not None:
            conditions.append(
                TLotdyninfo.pubTime <= datetime.fromtimestamp(pub_time_end)
            )
        stmt = (
            select(TLotdyninfo, TLotExtraInfo)
            .outerjoin(
                TLotExtraInfo,
                TLotExtraInfo.ref_id == TLotdyninfo.dynId,
            )
            .filter(and_(*conditions))
            .order_by(TLotdyninfo.pubTime.desc())
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            rows = res.all()
            items: list[TLotdyninfo] = []
            extra_map: dict[int, TLotExtraInfo] = {}
            for dyn_info, extra_info in rows:
                items.append(dyn_info)
                if extra_info is not None:
                    extra_map[dyn_info.dynId] = extra_info
            return items, extra_map

    @log_sql_retry_wrapper()
    async def countValidLotByUidList(self, uid_list: list[int | str]) -> dict[int, int]:
        """统计每个用户的有效抽奖数量（全量历史）"""
        async with self.async_session() as session:
            stmt = (
                select(TLotdyninfo.up_uid, func.count(TLotdyninfo.dynId))
                .filter(
                    and_(
                        TLotdyninfo.up_uid.in_(uid_list),
                        self._is_lot_condition(),
                    )
                )
                .group_by(TLotdyninfo.up_uid)
            )
            res = await session.execute(stmt)
            rows = res.all()
            return {int(row[0]): row[1] for row in rows}

    @log_sql_retry_wrapper()
    async def countValidLotByUidInTimeRange(
        self, uid_list: list[int | str], days: int = 14
    ) -> dict[int, int]:
        """统计每个用户在指定天数内发布的有效抽奖动态数量，用于剔除低活跃用户"""
        cutoff_time = datetime.fromtimestamp(int(time.time()) - days * 86400)
        async with self.async_session() as session:
            stmt = (
                select(TLotdyninfo.up_uid, func.count(TLotdyninfo.dynId))
                .filter(
                    and_(
                        TLotdyninfo.up_uid.in_(uid_list),
                        self._is_lot_condition(),
                        TLotdyninfo.pubTime >= cutoff_time,
                    )
                )
                .group_by(TLotdyninfo.up_uid)
            )
            res = await session.execute(stmt)
            rows = res.all()
            return {int(row[0]): row[1] for row in rows}

    @staticmethod
    def _fetched_orig_lot_condition():
        """「用户抓到的转发动态，其原动态属于抽奖」的统计条件。

        与 ``_is_lot_condition`` 的区别：这里统计的是「用户转发出去的原动态是否抽奖」，
        因此官方抽奖类型（含 lot_dyn_origin_dyn）都算命中，只看是否为抽奖动态本身。
        """
        return or_(
            TLotdyninfo.officialLotType.isnot(None),
            exists()
            .correlate_except(TLotExtraInfo)
            .where(
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                )
            ),
        )

    @staticmethod
    def _space_orig_dyn_id_expr():
        """从空间动态原始 JSON 里取出被转发原动态的 id（numeric），用于关联 t_lotdyninfo"""
        return func.cast(
            func.json_unquote(
                func.json_extract(TLotuserspaceresp.spaceRespJson, "$.orig.id_str")
            ),
            BigInteger,
        )

    @log_sql_retry_wrapper()
    async def getUserLotHitStatsByRound(
        self, uid_list: list[int | str], lot_round_id: int
    ) -> list[LotUserFetchStat]:
        """按轮次统计每个用户「空间里转发的原动态命中抽奖」的数量。

        口径说明：t_lotuserspaceresp 记录的是用户空间里抓到的动态（spaceOffset 为外层
        转发动态 id，各用户互不冲突），通过 spaceRespJson.orig.id_str 关联 t_lotdyninfo，
        判断该原动态是否为抽奖。

        只用于用户列表的展示字段（``last_round_lot_count`` / ``last_round_total_count``）；
        **剔除 / 裁剪口径已改为 new_orig / dup_ratio**（见
        ``getUserOrigNoveltyStatsByRound``），不再用这里的命中数做淘汰判断。
        """
        async with self.async_session() as session:
            stmt = (
                select(
                    TLotuserspaceresp.spaceUid,
                    func.count(TLotuserspaceresp.spaceOffset).label("total"),
                    func.coalesce(
                        func.sum(
                            case(
                                (self._fetched_orig_lot_condition(), 1),
                                else_=0,
                            )
                        ),
                        0,
                    ).label("lot"),
                )
                .join(
                    TLotdyninfo,
                    TLotdyninfo.dynId == self._space_orig_dyn_id_expr(),
                )
                .where(
                    and_(
                        TLotuserspaceresp.spaceUid.in_(uid_list),
                        TLotuserspaceresp.dynLotRound_id == lot_round_id,
                    )
                )
                .group_by(TLotuserspaceresp.spaceUid)
            )
            res = await session.execute(stmt)
            return [
                LotUserFetchStat(
                    uid=int(row[0]), total=int(row[1]), lot=int(row[2])
                )
                for row in res.all()
            ]

    @staticmethod
    def _round_start_expr(lot_round_id: int):
        """取某轮次的创建时间（标量子查询）：判断「动态是否本轮首次入库」的基准。

        ``t_lotdyninfo.created_at`` 是**首次** merge 时写入的时间（merge 只覆盖
        显式赋值过的字段，重复抓同一条动态不会刷新它），因此
        ``created_at >= 轮次创建时间`` 就等于「本轮首次入库」。
        """
        return (
            select(TLotmaininfo.created_at)
            .where(TLotmaininfo.lotRound_id == lot_round_id)
            .scalar_subquery()
        )

    @log_sql_retry_wrapper()
    async def getUserOrigNoveltyStatsByRound(
        self, uid_list: list[int | str], lot_round_id: int
    ) -> list[LotUserFetchStat]:
        """按轮次统计每个用户「去重原动态数 / 其中首次入库数」，用于剔除与裁剪。

        口径（与基线一致）：用户在空间里转发出去的原动态（去重），
        ``new_orig`` = 这些原动态里本轮首次入库的数量（原动态尚未入库也算新）。
        ``dup_ratio = 1 - new_orig / total_orig``，即「库里已存在」的占比。

        只统计原动态（``spaceRespJson.orig.id_str`` 非空）；纯原创动态不参与，
        因为源池账号的产出就是「替我们翻到别人的新抽奖」。
        """
        if not uid_list:
            return []
        round_start = self._round_start_expr(lot_round_id)
        orig_id_expr = self._space_orig_dyn_id_expr()
        is_new = or_(
            TLotdyninfo.created_at.is_(None),
            TLotdyninfo.created_at >= round_start,
        )
        async with self.async_session() as session:
            stmt = (
                select(
                    TLotuserspaceresp.spaceUid,
                    func.count(func.distinct(orig_id_expr)).label("total_orig"),
                    func.count(
                        func.distinct(case((is_new, orig_id_expr)))
                    ).label("new_orig"),
                )
                .outerjoin(
                    TLotdyninfo,
                    TLotdyninfo.dynId == orig_id_expr,
                )
                .where(
                    and_(
                        TLotuserspaceresp.spaceUid.in_(uid_list),
                        TLotuserspaceresp.dynLotRound_id == lot_round_id,
                    )
                )
                .group_by(TLotuserspaceresp.spaceUid)
            )
            res = await session.execute(stmt)
            return [
                LotUserFetchStat(
                    uid=int(row[0]),
                    total_orig=int(row[1] or 0),
                    new_orig=int(row[2] or 0),
                )
                for row in res.all()
            ]

    @log_sql_retry_wrapper()
    async def getUserAuthoredNewLotStatsByRound(
        self, uid_list: list[int | str], lot_round_id: int
    ) -> dict[int, int]:
        """按轮次统计每个用户「自己发布、本轮首次入库的有效抽奖动态」数量。

        补充 ``getUserOrigNoveltyStatsByRound`` 的盲区：按 up_uid 直接入池的发布者，
        空间里没有转发，``orig`` 口径恒为 0；它们的产出体现在「自己发布的抽奖」
        被本轮首次收录，因此单独统计，避免被当成零产出误剔除。
        """
        if not uid_list:
            return {}
        round_start = self._round_start_expr(lot_round_id)
        async with self.async_session() as session:
            stmt = (
                select(TLotdyninfo.up_uid, func.count(TLotdyninfo.dynId))
                .filter(
                    and_(
                        TLotdyninfo.up_uid.in_(uid_list),
                        TLotdyninfo.created_at >= round_start,
                        self._is_lot_condition(),
                    )
                )
                .group_by(TLotdyninfo.up_uid)
            )
            res = await session.execute(stmt)
            return {int(row[0]): int(row[1]) for row in res.all() if row[0] is not None}

    @log_sql_retry_wrapper()
    async def getRoundNoveltyStats(self, lot_round_id: int) -> RoundNoveltyStat:
        """聚合单轮指标：去重 orig / 新增 orig / dup_ratio / 覆盖 UP 数 / 收录滞后。

        - ``new_orig`` / ``total_orig`` 口径同 ``getUserOrigNoveltyStatsByRound``；
        - ``distinct_up``：本轮翻到的原动态涉及多少个不同的 UP（源池覆盖广度）；
        - ``avg_lag_hours``：本轮新入库的**抽奖**动态从发布到收录的平均小时数。
        """
        round_start = self._round_start_expr(lot_round_id)
        orig_id_expr = self._space_orig_dyn_id_expr()
        is_new = or_(
            TLotdyninfo.created_at.is_(None),
            TLotdyninfo.created_at >= round_start,
        )
        async with self.async_session() as session:
            stmt = (
                select(
                    func.count(func.distinct(orig_id_expr)).label("total_orig"),
                    func.count(
                        func.distinct(case((is_new, orig_id_expr)))
                    ).label("new_orig"),
                    func.count(func.distinct(TLotdyninfo.up_uid)).label("distinct_up"),
                )
                .outerjoin(
                    TLotdyninfo,
                    TLotdyninfo.dynId == orig_id_expr,
                )
                .where(TLotuserspaceresp.dynLotRound_id == lot_round_id)
            )
            row = (await session.execute(stmt)).first()
            lag_stmt = select(
                func.avg(
                    func.timestampdiff(
                        literal_column("SECOND"),
                        TLotdyninfo.pubTime,
                        TLotdyninfo.created_at,
                    )
                )
            ).filter(
                and_(
                    TLotdyninfo.dynLotRound_id == lot_round_id,
                    TLotdyninfo.created_at >= round_start,
                    self._is_lot_condition(),
                )
            )
            lag_seconds = (await session.execute(lag_stmt)).scalar()
        total_orig = int(row[0] or 0) if row else 0
        new_orig = int(row[1] or 0) if row else 0
        distinct_up = int(row[2] or 0) if row else 0
        return RoundNoveltyStat(
            lot_round_id=lot_round_id,
            total_orig=total_orig,
            new_orig=new_orig,
            distinct_up=distinct_up,
            avg_lag_hours=round(float(lag_seconds or 0) / 3600, 2),
        )

    @log_sql_retry_wrapper()
    async def getUserUpCoverage(
        self, uid_list: list[int | str], days: int = 3
    ) -> dict[int, set[int]]:
        """统计每个源账号在最近 N 轮里「翻到了哪些 UP 的原动态」，用于多样性惩罚。

        返回 ``{uid: {up_uid, ...}}``：两个账号的 UP 覆盖集合越接近（Jaccard 越高），
        说明它们在翻同一批人，裁剪时应优先保留覆盖不同的账号。
        """
        if not uid_list:
            return {}
        latest_round = select(func.max(TLotmaininfo.lotRound_id)).scalar_subquery()
        async with self.async_session() as session:
            stmt = (
                select(
                    TLotuserspaceresp.spaceUid,
                    TLotdyninfo.up_uid,
                )
                .outerjoin(
                    TLotdyninfo,
                    TLotdyninfo.dynId == self._space_orig_dyn_id_expr(),
                )
                .where(
                    and_(
                        TLotuserspaceresp.spaceUid.in_(uid_list),
                        TLotuserspaceresp.dynLotRound_id > latest_round - days,
                        TLotdyninfo.up_uid.isnot(None),
                        TLotdyninfo.up_uid > 0,
                    )
                )
                .group_by(TLotuserspaceresp.spaceUid, TLotdyninfo.up_uid)
            )
            res = await session.execute(stmt)
            coverage: dict[int, set[int]] = {}
            for row in res.all():
                coverage.setdefault(int(row[0]), set()).add(int(row[1]))
            return coverage

    @staticmethod
    def _overlap_lot_condition():
        """覆盖冗余剔除口径：只认真正的抽奖动态。

        - 官方/预约/充电抽奖：``officialLotType`` 属于这三种枚举值；
          ``抽奖动态的源动态`` 只是转发来源标记，不代表抽奖，必须排除；
        - 普通抽奖：``t_lot_extra_info`` 中 ``lot_type='common'`` 且 ``is_lot=1``。
        """
        official_types = [
            OfficialLotType.reserve_lot.value,
            OfficialLotType.charge_lot.value,
            OfficialLotType.official_lot.value,
        ]
        return or_(
            TLotdyninfo.officialLotType.in_(official_types),
            exists()
            .correlate_except(TLotExtraInfo)
            .where(
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                )
            ),
        )

    @log_sql_retry_wrapper()
    async def getUserLotOrigIdSetsByWindow(
        self, uid_list: list[int | str], days: int = 7
    ) -> dict[int, set[int]]:
        """取每个转发号近 N 天抓到的抽奖原动态集合，返回 ``{uid: {dynId, ...}}``。

        数据来自 ``t_lotuserspaceresp`` 中最近的轮次（``t_lotmaininfo.created_at``
        在窗口内），通过 ``spaceRespJson.$.orig.id_str`` 关联 ``t_lotdyninfo``；
        只保留 is_lot=1 的抽奖动态（含官方抽奖类型），非抽奖不参与。
        """
        if not uid_list:
            return {}
        cutoff = datetime.fromtimestamp(int(time.time()) - max(0, days) * 86400)
        orig_id_expr = self._space_orig_dyn_id_expr()
        async with self.async_session() as session:
            stmt = (
                select(TLotuserspaceresp.spaceUid, orig_id_expr)
                .join(
                    TLotmaininfo,
                    TLotmaininfo.lotRound_id == TLotuserspaceresp.dynLotRound_id,
                )
                .join(
                    TLotdyninfo,
                    TLotdyninfo.dynId == orig_id_expr,
                )
                .where(
                    and_(
                        TLotuserspaceresp.spaceUid.in_(uid_list),
                        TLotmaininfo.created_at >= cutoff,
                        self._overlap_lot_condition(),
                    )
                )
                .distinct()
            )
            res = await session.execute(stmt)
            result: dict[int, set[int]] = {}
            for row in res.all():
                if row[1] is None:
                    continue
                dyn_id = int(row[1])
                if dyn_id <= 0:
                    continue
                result.setdefault(int(row[0]), set()).add(dyn_id)
            return result

    @log_sql_retry_wrapper()
    async def getAuthoredLotIdSetsByWindow(
        self, uid_list: list[int | str], days: int = 7
    ) -> dict[int, set[int]]:
        """取发布者在近 N 天内已入库抽奖动态的 dynId 集合，返回 ``{uid: {dynId}}``。

        用于覆盖冗余剔除的「覆盖来源」：池内发布者自己发布的抽奖（``up_uid``）
        也属于已有覆盖，转发号独有的抽奖必须先排除这些集合。
        """
        if not uid_list:
            return {}
        cutoff = datetime.fromtimestamp(int(time.time()) - max(0, days) * 86400)
        async with self.async_session() as session:
            stmt = (
                select(TLotdyninfo.up_uid, TLotdyninfo.dynId)
                .where(
                    and_(
                        TLotdyninfo.up_uid.in_(uid_list),
                        TLotdyninfo.created_at >= cutoff,
                        self._overlap_lot_condition(),
                    )
                )
                .distinct()
            )
            res = await session.execute(stmt)
            result: dict[int, set[int]] = {}
            for row in res.all():
                if row[0] is None or row[1] is None:
                    continue
                dyn_id = int(row[1])
                if dyn_id <= 0:
                    continue
                result.setdefault(int(row[0]), set()).add(dyn_id)
            return result

    @log_sql_retry_wrapper()
    async def getRecentLotUpUids(
        self, days: int = 7, limit: int = 10
    ) -> list[tuple[int, str]]:
        """取最近 N 天有效抽奖动态的 UP（按最近发布排序），作为第一优先候选来源。

        源池长期封闭的直接原因是「只抓转发者」：一处抽奖被 60 个源账号共同转发，
        翻来翻去都是同一批原动态。直接把「抽奖发布者」加入源池，才能引入新的
        up_uid 覆盖。返回 ``[(up_uid, author_name), ...]``。

        「同一 up_uid 近 7 天出现多个 authorName」说明该 uid 是转发号（历史源动态
        误写转发者 uid，其 authorName 是各原作者名），按转发号排除，避免补进源池。
        """
        now_ts = int(time.time())
        cutoff_time = datetime.fromtimestamp(now_ts - days * 86400)
        repost_check_cutoff = datetime.fromtimestamp(now_ts - 7 * 86400)
        repost_uids = (
            select(TLotdyninfo.up_uid)
            .filter(
                and_(
                    TLotdyninfo.pubTime >= repost_check_cutoff,
                    TLotdyninfo.up_uid.isnot(None),
                    TLotdyninfo.up_uid > 0,
                )
            )
            .group_by(TLotdyninfo.up_uid)
            .having(func.count(func.distinct(TLotdyninfo.authorName)) > 1)
            .scalar_subquery()
        )
        async with self.async_session() as session:
            stmt = (
                select(
                    TLotdyninfo.up_uid,
                    func.max(TLotdyninfo.authorName).label("author"),
                    func.max(TLotdyninfo.pubTime).label("latest_pub"),
                )
                .filter(
                    and_(
                        self._is_lot_condition(),
                        TLotdyninfo.pubTime >= cutoff_time,
                        TLotdyninfo.up_uid.isnot(None),
                        TLotdyninfo.up_uid > 0,
                        TLotdyninfo.up_uid.notin_(repost_uids),
                    )
                )
                .group_by(TLotdyninfo.up_uid)
                .order_by(func.max(TLotdyninfo.pubTime).desc())
                .limit(limit)
            )
            res = await session.execute(stmt)
            return [
                (int(row[0]), str(row[1] or ""))
                for row in res.all()
                if row[0] is not None
            ]

    @log_sql_retry_wrapper()
    async def get_existing_dyn_ids(
        self, dyn_ids: Sequence[int | str]
    ) -> set[int]:
        """批量判断动态是否已入库（主键 IN，只取 dynId 小字段）。

        用于空间翻页的「提前停止」：连续 K 条 orig 都已在库里，说明后续都是老数据。
        """
        if not dyn_ids:
            return set()
        async with self.async_session() as session:
            stmt = select(TLotdyninfo.dynId).filter(TLotdyninfo.dynId.in_(dyn_ids))
            res = await session.execute(stmt)
            return {int(x) for x in res.scalars().all()}

    @log_sql_retry_wrapper()
    async def getUserLotStatsByRound(
        self, uid_list: list[int | str], lot_round_id: int
    ) -> dict[int, dict]:
        """获取指定轮次中每个用户的抽奖统计：{uid: {'total': int, 'lot_count': int}}"""
        async with self.async_session() as session:
            # lot_count: 官方抽奖 + t_lot_extra_info.is_lot=1 的记录
            lot_count_expr = func.sum(
                case(
                    (TLotdyninfo.officialLotType.isnot(None), 1),
                    (
                        exists()
                        .where(
                            and_(
                                TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                                TLotExtraInfo.lot_type == "common",
                                TLotExtraInfo.is_lot == 1,
                            )
                        )
                        .correlate(TLotdyninfo),
                        1,
                    ),
                    else_=0,
                )
            ).label("lot_count")
            stmt = (
                select(
                    TLotdyninfo.up_uid,
                    func.count(TLotdyninfo.dynId).label("total"),
                    lot_count_expr,
                )
                .filter(
                    and_(
                        TLotdyninfo.up_uid.in_(uid_list),
                        TLotdyninfo.dynLotRound_id == lot_round_id,
                    )
                )
                .group_by(TLotdyninfo.up_uid)
            )
            res = await session.execute(stmt)
            rows = res.all()
            return {
                int(row[0]): {
                    "total": row[1],
                    "lot_count": row[2] or 0,
                }
                for row in rows
            }

    @log_sql_retry_wrapper()
    async def getAllLotDynByLotRoundNum(
        self, LotRoundNum: int, offset: int = 0, page_size=0
    ) -> list[TLotdyninfo]:
        """
        根据轮次数量获取最新的抽奖信息
        :param page_size: 当page_size为0时，获取本轮全部内容
        :param offset: 只有当page_size有效时生效
        :param LotRoundNum:
        :return:
        """

        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(
                    and_(
                        TLotdyninfo.dynLotRound_id == LotRoundNum,
                        self._is_lot_condition(),
                    )
                )
                .order_by(TLotdyninfo.dynId.desc())
            )
            if page_size:
                sql = sql.offset(offset).limit(page_size)
            else:
                # 未给 page_size 时默认 limit 1000，避免全量返回
                sql = sql.limit(1000)
            res = await session.execute(sql)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getAllLotDynInfoByRoundNum(
        self, LotRoundNum: int
    ) -> Sequence[TLotdyninfo]:
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(TLotdyninfo.dynLotRound_id == LotRoundNum)
                .order_by(TLotdyninfo.dynId.desc())
            )
            res = await session.execute(sql)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def isExistDynInfoByDynId(self, DynId: str) -> Optional[Row]:
        """判断动态是否已入库，只取 dynId / officialLotType 两个小字段。

        rawJsonStr 已垂直拆到 t_lotdyninfo_raw，这里不能再整行读（单行约 8KB）；
        需要原始 JSON 的场景请配套调用 ``get_raw_json_by_dyn_id``。
        """
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo.dynId, TLotdyninfo.officialLotType)
                .filter(TLotdyninfo.dynId == DynId)
                .limit(1)
            )
            res = await session.execute(sql)
            return res.first()

    @log_sql_retry_wrapper()
    async def get_raw_json_by_dyn_id(self, dyn_id: int | str) -> dict | None:
        """按 dynId 从分表取原始动态 JSON（单行主键查询）。"""
        async with self.async_session() as session:
            sql = select(TLotdyninfoRaw.rawJsonStr).filter(
                TLotdyninfoRaw.dynId == dyn_id
            )
            res = await session.execute(sql)
            return res.scalar()

    @log_sql_retry_wrapper()
    async def get_raw_json_by_dyn_ids(
        self, dyn_ids: Sequence[int | str]
    ) -> dict[int, dict]:
        """批量取原始动态 JSON，返回 {dynId: rawJsonStr}（一次主键 IN 查询）。"""
        if not dyn_ids:
            return {}
        async with self.async_session() as session:
            sql = select(TLotdyninfoRaw.dynId, TLotdyninfoRaw.rawJsonStr).filter(
                TLotdyninfoRaw.dynId.in_(dyn_ids)
            )
            res = await session.execute(sql)
            return {int(row[0]): row[1] for row in res.all() if row[1] is not None}

    @log_sql_retry_wrapper()
    async def getAlldyid(self, ret_limit=10000) -> list[str]:
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo.dynId)
                .order_by(TLotdyninfo.dynId.desc())
                .limit(ret_limit)
            )
            res = await session.execute(sql)
            ret_list = res.scalars().all()
            return ret_list

    @log_sql_retry_wrapper()
    async def getAllLotdyid(self, ret_limit=10000) -> list[str]:
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo.dynId)
                .filter(self._is_lot_condition())
                .order_by(TLotdyninfo.dynId.desc())
                .limit(ret_limit)
            )
            res = await session.execute(sql)
            ret_list = res.scalars().all()
            return ret_list

    @staticmethod
    def _normalize_raw_json(raw_json: object) -> object | None:
        """把「空」的 rawJsonStr 归一成 `None`，避免写进 JSON 字面量 `'null'`。

        历史问题：`rawJsonStr` 列是 JSON 类型且没开 `none_as_null`，Python `None`
        会被序列化成字符串 `'null'` 存进去（生产 t_lotdyninfo 有 370 行这种）。
        这类行既不能被解析成大模型输入，也会让归档/回补判断（`IS NULL`）漏掉，
        所以写入前统一判空：None / 空白串 / 'null' / 解析结果为 None 一律当空。

        :param raw_json: 调用方传来的原始 JSON（dict / list / str / None）
        :return: 可直接写库的值；空值返回 None（调用方据此跳过原始 JSON 落库）
        """
        if raw_json is None:
            return None
        if isinstance(raw_json, str):
            text_value = raw_json.strip()
            if text_value in {"", "null", "None", "NULL"}:
                return None
            try:
                parsed = json.loads(text_value)
            except json.JSONDecodeError:
                # 非法 JSON 无法作为原始快照使用，按空处理（不抛，避免阻断入库）
                return None
            return parsed
        return raw_json

    @log_sql_retry_wrapper()
    async def addDynInfo(
        self, DynInfo: TLotdyninfo, need_comment: int | None = None
    ) -> None:
        """
        直接把最新的动态信息merge进去，同时发布到 MQ 异步提取奖品信息
        :param DynInfo: 动态信息
        :param need_comment: 是否需要人工评论（来自 manual_reply_judge，非大模型结果）
        """
        async with self.add_dyn_info_lock:
            raw_json = self._normalize_raw_json(DynInfo.rawJsonStr)
            created_at = DynInfo.created_at or datetime.now()
            # rawJsonStr 已垂直拆到 t_lotdyninfo_raw：主表只写元数据，
            # 原始 JSON 同一事务写分表；调用方对象上的值用完即还原。
            DynInfo.rawJsonStr = None
            try:
                async with self.async_session() as session:
                    await session.merge(DynInfo)
                    if raw_json is not None:
                        # upsert：命中已有行只更新 JSON，保留首次收录时间
                        # （重复爬同一条动态不能把 created_at 刷新成今天，
                        #  否则分表归档窗口判断会失真）
                        raw_stmt = mysql_insert(TLotdyninfoRaw).values(
                            dynId=DynInfo.dynId,
                            rawJsonStr=raw_json,
                            created_at=created_at,
                        )
                        raw_stmt = raw_stmt.on_duplicate_key_update(
                            rawJsonStr=raw_stmt.inserted.rawJsonStr
                        )
                        await session.execute(raw_stmt)
                    await session.commit()
            finally:
                DynInfo.rawJsonStr = raw_json

        if DynInfo.dynContent and DynInfo.dynId:
            # 不再在此同步调用大模型提取，改为投递到入库队列（biliopusdb 队列），
            # 由消费者判断数据库是否已存在提取信息 + redis 锁去重后，再调用大模型写库。
            await BiliLotDataPublisher.pub_prize_extract_from_dyn(
                dyn_id=DynInfo.dynId,
                dyn_content=DynInfo.dynContent,
                dyn_publish_time=DynInfo.pubTime,
                lot_type="common",
                need_comment=need_comment,
                comment_count=DynInfo.commentCount,
                forward_count=DynInfo.repostCount,
            )

    @staticmethod
    def _is_lot_condition():
        """返回「是抽奖动态」的 SQL 条件：官方/预约/充电抽奖，或 t_lot_extra_info 中 is_lot=1

        注意：exists 子查询通过 correlate_except(TLotExtraInfo) 将 TLotExtraInfo 声明为非关联表，
        避免外层 query 有 LEFT JOIN TLotExtraInfo 时发生 auto-correlation 冲突。
        """
        return or_(
            and_(
                TLotdyninfo.officialLotType.isnot(None),
                TLotdyninfo.officialLotType != OfficialLotType.lot_dyn_origin_dyn.value,
            ),
            exists()
            .correlate_except(TLotExtraInfo)
            .where(
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                )
            ),
        )

    @staticmethod
    def _exclude_official_lot_condition():
        """返回「排除官方抽奖数据」的 SQL 条件。

        ``t_lotdyninfo.officialLotType`` 记录官方抽奖类型（预约/充电/官方抽奖），
        这类记录属于官方抽奖源动态，各自有独立接口；第三方抽奖取数时需排除，
        避免同一动态被第三方流程重复参与。空值（含空字符串）与
        ``抽奖动态的源动态`` 不属于官方抽奖活动，仍保留。
        """
        official_types = [
            OfficialLotType.reserve_lot.value,
            OfficialLotType.charge_lot.value,
            OfficialLotType.official_lot.value,
        ]
        return or_(
            TLotdyninfo.officialLotType.is_(None),
            TLotdyninfo.officialLotType == "",
            TLotdyninfo.officialLotType.notin_(official_types),
        )

    @log_sql_retry_wrapper()
    async def getDynInfoByDynamicId(self, dynamic_id: int | str) -> TLotdyninfo | None:
        """
        直接把最新的动态信息merge进去
        :param dynamic_id:
        :return:
        """
        async with self.async_session() as session:
            sql = select(TLotdyninfo).filter(TLotdyninfo.dynId == dynamic_id).limit(1)
            res = await session.execute(sql)
            ret = res.scalars().first()

            return ret

    # endregion

    # region LotUserInfo增删改查
    @log_sql_retry_wrapper()
    async def getLotUserInfoByUid(self, uid: int) -> TLotuserinfo | None:
        async with self.async_session() as session:
            sql = select(TLotuserinfo).filter(TLotuserinfo.uid == uid).limit(1)
            res = await session.execute(sql)
            ret = res.scalars().first()

            return ret

    @log_sql_retry_wrapper()
    async def getLotUserInfoByUidList(
        self, uid_list: list[int | str]
    ) -> dict[int, TLotuserinfo]:
        """批量获取用户的 TLotuserinfo，返回 {uid: TLotuserinfo}"""
        if not uid_list:
            return {}
        async with self.async_session() as session:
            sql = select(TLotuserinfo).filter(TLotuserinfo.uid.in_(uid_list))
            res = await session.execute(sql)
            rows = res.scalars().all()
            return {int(row.uid): row for row in rows}

    @log_sql_retry_wrapper()
    async def addLotUserInfo(self, LotUserInfo: TLotuserinfo):
        async with self.async_session() as session:
            await session.merge(LotUserInfo)
            await session.commit()

    # endregion

    # region 空间响应的增删改查
    @log_sql_retry_wrapper()
    async def getSpaceRespByRoundId(
        self, round_id: int | str
    ) -> Sequence[TLotuserspaceresp]:
        """
        获取所有比offset值大的动态，也就是获取offset值之后发布的动态
        :param uid:
        :param offset:
        :return:
        """
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(TLotuserspaceresp.dynLotRound_id == round_id)
                .order_by(TLotuserspaceresp.spaceOffset.desc())
            )
            res = await session.execute(sql)
            ret = res.scalars().all()
            return ret

    @log_sql_retry_wrapper()
    async def getSpaceRespTillOffset(
        self, uid: int | str, offset: int | str, round_id: int | str | None = None
    ) -> list[dict]:
        """
        获取所有比offset值大的动态，也就是获取offset值之后发布的动态
        :param uid:
        :param offset:
        :param round_id: 指定轮次时仅返回该轮获取到的空间动态。断点续爬必须限定轮次，
            否则会把上一轮（或更早轮次）的历史动态一并恢复出来，导致本轮"获取到的动态数量"被放大
        :return:
        """
        if offset is None:
            offset = ""
        # round_id 为空时保持原有的全轮次行为（向后兼容）
        round_filter = (
            [TLotuserspaceresp.dynLotRound_id == round_id]
            if round_id is not None
            else []
        )
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(
                    and_(
                        TLotuserspaceresp.spaceUid == uid,
                        TLotuserspaceresp.spaceOffset >= offset,
                        *round_filter,
                    )
                )
                .order_by(TLotuserspaceresp.spaceOffset.desc())
            )
            res = await session.execute(sql)
            ret: list[TLotuserspaceresp] = res.scalars().all()
            return [x.spaceRespJson for x in ret]

    @log_sql_retry_wrapper()
    async def addSpaceResp(self, LotUserSpaceResp: TLotuserspaceresp):
        async with self.async_session() as session:
            await session.merge(LotUserSpaceResp)
            await session.commit()

    @log_sql_retry_wrapper()
    async def addSpaceRespBatch(self, items: list[TLotuserspaceresp]) -> None:
        """一页空间动态只开一次会话 / 一次提交。

        历史实现逐条 ``addSpaceResp``，每页 10~20 条就是 10~20 次 commit，
        单用户翻页时会把大量时间花在事务开销上。merge 语义保持不变
        （``spaceOffset`` 主键冲突时更新）。
        """
        if not items:
            return
        async with self.async_session() as session:
            for item in items:
                await session.merge(item)
            await session.commit()

    @log_sql_retry_wrapper()
    async def getOldestSpaceDynInfoByUid(self, uid: int) -> int:
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(TLotuserspaceresp.spaceUid == uid)
                .order_by(TLotuserspaceresp.spaceOffset.asc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret: TLotuserspaceresp = res.scalars().first()
            if ret:
                return ret.spaceOffset
            else:
                return 0

    @log_sql_retry_wrapper()
    async def getNewestSpaceDynInfoByUid(self, uid: int) -> int:
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(TLotuserspaceresp.spaceUid == uid)
                .order_by(TLotuserspaceresp.spaceOffset.desc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret: TLotuserspaceresp = res.scalars().first()
            if ret:
                return ret.spaceOffset
            else:
                return 0

    @log_sql_retry_wrapper()
    async def getOldestSpaceOffsetByUidRoundId(self, uid: int, round_id: int) -> int:
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(
                    and_(
                        TLotuserspaceresp.spaceUid == uid,
                        TLotuserspaceresp.dynLotRound_id == round_id,
                    )
                )
                .order_by(TLotuserspaceresp.spaceOffset.asc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret: TLotuserspaceresp = res.scalars().first()
            if ret:
                return ret.spaceOffset
            else:
                return 0

    @log_sql_retry_wrapper()
    async def get_lot_user_info_updatetime_by_uid(
        self, uid: int | str
    ) -> datetime | None:
        async with self.async_session() as session:
            sql = (
                select(TLotuserinfo.updatetime)
                .filter(TLotuserinfo.uid == uid)
                .order_by(TLotuserinfo.uid.desc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret = res.scalars().first()
            return ret

    # endregion

    @log_sql_retry_wrapper()
    async def isExistSpaceInfoByDynId(self, dynamic_id) -> TLotuserspaceresp | None:
        async with self.async_session() as session:
            sql = (
                select(TLotuserspaceresp)
                .filter(TLotuserspaceresp.spaceOffset == str(dynamic_id))
                .limit(1)
            )
            res = await session.execute(sql)
            ret = res.scalars().first()
            return ret

    @log_sql_retry_wrapper()
    async def getLatestLotDynInfoByUid(self, uid: int | str) -> TLotdyninfo | None:
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(and_(TLotdyninfo.up_uid == uid, self._is_lot_condition()))
                .order_by(TLotdyninfo.dynId.desc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret = res.scalars().first()
            return ret

    @log_sql_retry_wrapper()
    async def getDynInfoByIds(self, dyn_ids: list[int | str]) -> Sequence[TLotdyninfo]:
        """按 dynamic_id 批量取动态记录（用于 MQ 未处理完的补偿重投）"""
        if not dyn_ids:
            return []
        async with self.async_session() as session:
            sql = select(TLotdyninfo).filter(TLotdyninfo.dynId.in_(dyn_ids))
            res = await session.execute(sql)
            return res.scalars().all()

    @log_sql_retry_wrapper()
    async def getLatestLotDynInfoByUidList(
        self, uid_list: list[int | str]
    ) -> Sequence[TLotdyninfo]:
        """按 uid 批量取各自最新的抽奖动态，仅加载判定所需字段。

        分两步查询，避免 ``dynId IN (SELECT max(...))`` 被优化器退化为外表全表扫描：
        1. 按 (up_uid, dynId) 索引取每个 uid 的最大 dynId；
        2. 按主键 dynId 取详情，不加载 rawJsonStr / dynContent 等大字段。
        """
        if not uid_list:
            return []
        async with self.async_session() as session:
            latest_dyn_ids = (
                select(func.max(TLotdyninfo.dynId))
                .where(TLotdyninfo.up_uid.in_(uid_list), self._is_lot_condition())
                .group_by(TLotdyninfo.up_uid)
            )
            dyn_ids = (await session.execute(latest_dyn_ids)).scalars().all()
            if not dyn_ids:
                return []

            stmt = (
                select(TLotdyninfo)
                .options(
                    load_only(
                        TLotdyninfo.dynId,
                        TLotdyninfo.up_uid,
                        TLotdyninfo.pubTime,
                        TLotdyninfo.authorName,
                    )
                )
                .where(TLotdyninfo.dynId.in_(dyn_ids))
            )
            result = await session.execute(stmt)
            records = result.scalars().all()
            return records

    @log_sql_retry_wrapper()
    async def getLatestLotDyn(self) -> TLotdyninfo | None:
        """获取最新的一条抽奖动态"""
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(self._is_lot_condition())
                .order_by(TLotdyninfo.pubTime.desc())
                .limit(1)
            )
            res = await session.execute(sql)
            ret = res.scalars().first()
            return ret

    @log_sql_retry_wrapper()
    async def getRecentHotLotDyns(
        self, days: int = 7, top_n: int = 10
    ) -> Sequence[TLotdyninfo]:
        """获取最近 N 天内互动数（评论+转发）最高的 top_n 条抽奖动态。
        用于从高热度抽奖动态的评论区挖掘潜在抽奖用户。

        :param days: 时间范围（天）
        :param top_n: 返回条数
        """
        cutoff_time = datetime.fromtimestamp(int(time.time()) - days * 86400)
        async with self.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .filter(
                    and_(
                        self._is_lot_condition(),
                        TLotdyninfo.pubTime >= cutoff_time,
                        TLotdyninfo.commentCount > 0,
                    )
                )
                .order_by((TLotdyninfo.commentCount + TLotdyninfo.repostCount).desc())
                .limit(top_n)
            )
            res = await session.execute(sql)
            return res.scalars().all()

    @log_sql_retry_wrapper()
    async def getRidAndTypeByDynId(self, dyn_id: int | str) -> tuple[int, int] | None:
        """查询特殊动态（视频/转发等）的 rid 与 dynamic_type 映射。
        t_riddynid 表仅记录非纯文本动态（如 type=8 视频、type=4 转发）的
        rid -> dynamic_id 对应关系，用于通过 rid+type 反查 dynamic_id 或根据
        dynamic_id 获取评论区所需的 rid+type。纯文本动态不在此表中。
        """
        async with self.async_session() as session:
            sql = select(TRiddynid).filter(TRiddynid.dynamic_id == int(dyn_id)).limit(1)
            res = await session.execute(sql)
            ret = res.scalars().first()
            if ret:
                return ret.rid, ret.dynamic_type
            return None

    def _grand_prize_condition(self, is_grand_prize: bool):
        """「只看大奖 / 排除大奖」条件（lot_type=common 的 t_lot_extra_info）

        True  → 存在 is_grand_prize=1 的记录；
        False → 不存在（含没有 extra_info 记录的动态），与 lotdata 侧口径一致
        （见 DynDetailSqlHelperMysqlVer.query_lottery 的 is_grand_prize 分支）。
        """
        exists_clause = (
            exists()
            .where(
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_grand_prize == 1,
                )
            )
            .correlate(TLotdyninfo)
        )
        return exists_clause if is_grand_prize else ~exists_clause

    @log_sql_retry_wrapper()
    async def getLotDynListPaginated(
        self,
        page_num: int = 1,
        page_size: int = 20,
        sort_by: str = "pubTime",
        sort_order: str = "desc",
        is_lot: bool | None = True,
        pub_time_start: int | None = None,
        pub_time_end: int | None = None,
        created_at_start: int | None = None,
        created_at_end: int | None = None,
        is_grand_prize: bool | None = None,
        exclude_official_lot: bool = False,
    ) -> tuple[list[TLotdyninfo], int]:
        """分页获取抽奖动态列表，支持排序和时间筛选

        :param page_num: 页码，从1开始
        :param page_size: 每页数量
        :param sort_by: 排序字段，支持 pubTime / created_at
        :param sort_order: 排序方向，asc / desc
        :param is_lot: 筛选是否抽奖，None 表示不过滤
        :param is_grand_prize: 大奖筛选：True-只看大奖 / False-排除大奖 / None-不过滤
        :param exclude_official_lot: 是否排除官方抽奖类型（预约/充电/官方抽奖）的记录
        :param pub_time_start: 发布时间起始（Unix 时间戳，秒）
        :param pub_time_end: 发布时间截止（Unix 时间戳，秒）
        :param created_at_start: 创建时间起始（Unix 时间戳，秒）
        :param created_at_end: 创建时间截止（Unix 时间戳，秒）
        :return: (items, total)
        """
        async with self.async_session() as session:
            conditions = []
            if is_lot is not None:
                conditions.append(
                    self._is_lot_condition() if is_lot else ~self._is_lot_condition()
                )
            if exclude_official_lot:
                conditions.append(self._exclude_official_lot_condition())
            if pub_time_start is not None:
                conditions.append(
                    TLotdyninfo.pubTime >= datetime.fromtimestamp(pub_time_start)
                )
            if pub_time_end is not None:
                conditions.append(
                    TLotdyninfo.pubTime <= datetime.fromtimestamp(pub_time_end)
                )
            if created_at_start is not None:
                conditions.append(
                    TLotdyninfo.created_at >= datetime.fromtimestamp(created_at_start)
                )
            if created_at_end is not None:
                conditions.append(
                    TLotdyninfo.created_at <= datetime.fromtimestamp(created_at_end)
                )
            if is_grand_prize is not None:
                conditions.append(self._grand_prize_condition(is_grand_prize))

            sort_column = getattr(TLotdyninfo, sort_by, TLotdyninfo.pubTime)
            order_clause = (
                sort_column.asc() if sort_order == "asc" else sort_column.desc()
            )
            offset = max(0, (page_num - 1) * page_size)

            # 分为 COUNT + DATA 两条独立查询：COUNT 走索引覆盖，DATA 仅扫 LIMIT 行
            total = (
                await session.execute(
                    select(func.count(TLotdyninfo.dynId)).where(*conditions)
                )
            ).scalar() or 0

            data_stmt = (
                select(TLotdyninfo)
                .where(*conditions)
                .order_by(order_clause)
                .offset(offset)
                .limit(page_size)
            )
            data_res = await session.execute(data_stmt)
            items = list(data_res.scalars().all())

            return items, total

    @log_sql_retry_wrapper()
    async def getLotDynListPaginatedWithPrizes(
        self,
        page_num: int = 1,
        page_size: int = 20,
        sort_by: str = "pubTime",
        sort_order: str = "desc",
        is_lot: bool | None = True,
        pub_time_start: int | None = None,
        pub_time_end: int | None = None,
        created_at_start: int | None = None,
        created_at_end: int | None = None,
        is_grand_prize: bool | None = None,
    ) -> tuple[list[TLotdyninfo], int, dict[int, TLotExtraInfo]]:
        """分页获取抽奖动态列表，并通过 LEFT JOIN 一次查询附带 t_lot_extra_info

        奖品信息（prize_names/lottery_time）已并入 t_lot_extra_info，
        使用 LEFT JOIN 替代原先的独立二次查询，减少数据库往返。

        :param is_grand_prize: 大奖筛选：True-只看大奖 / False-排除大奖 / None-不过滤
        :return: (items, total, extra_map) — extra_map 以 dynId(=ref_id) 为键
        """
        async with self.async_session() as session:
            # --- 构建共用时间筛选条件（COUNT 与 data 查询共用）---
            time_conditions = []
            if pub_time_start is not None:
                time_conditions.append(
                    TLotdyninfo.pubTime >= datetime.fromtimestamp(pub_time_start)
                )
            if pub_time_end is not None:
                time_conditions.append(
                    TLotdyninfo.pubTime <= datetime.fromtimestamp(pub_time_end)
                )
            if created_at_start is not None:
                time_conditions.append(
                    TLotdyninfo.created_at >= datetime.fromtimestamp(created_at_start)
                )
            if created_at_end is not None:
                time_conditions.append(
                    TLotdyninfo.created_at <= datetime.fromtimestamp(created_at_end)
                )
            if is_grand_prize is not None:
                time_conditions.append(self._grand_prize_condition(is_grand_prize))

            sort_column = getattr(TLotdyninfo, sort_by, TLotdyninfo.pubTime)
            order_clause = (
                sort_column.asc() if sort_order == "asc" else sort_column.desc()
            )
            offset = max(0, (page_num - 1) * page_size)

            # 第三方抽奖列表：is_lot 仅由 t_lot_extra_info.is_lot 决定。
            # 官方/预约/充电抽奖的 officialLotType 列不在此接口的筛选范围内
            # （它们各自有独立接口，混入会产生错误的 total 与冗余数据）。
            common_is_lot_exists = (
                exists()
                .where(
                    and_(
                        TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                        TLotExtraInfo.lot_type == "common",
                        TLotExtraInfo.is_lot == 1,
                    )
                )
                .correlate(TLotdyninfo)
            )

            # --- 1. COUNT 查询 ---
            if is_lot is True:
                if time_conditions:
                    # 有时间筛选时必须关联 t_lotdyninfo 的时间列
                    total = (
                        await session.execute(
                            select(func.count(TLotdyninfo.dynId)).where(
                                *time_conditions, common_is_lot_exists
                            )
                        )
                    ).scalar() or 0
                else:
                    # 无时间筛选：直接统计 t_lot_extra_info（走 idx_lot_type_is_lot，极快）
                    total = (
                        await session.execute(
                            select(func.count())
                            .select_from(TLotExtraInfo)
                            .where(
                                TLotExtraInfo.lot_type == "common",
                                TLotExtraInfo.is_lot == 1,
                            )
                        )
                    ).scalar() or 0
            elif is_lot is False:
                total = (
                    await session.execute(
                        select(func.count(TLotdyninfo.dynId)).where(
                            *time_conditions, ~common_is_lot_exists
                        )
                    )
                ).scalar() or 0
            else:
                total = (
                    await session.execute(
                        select(func.count(TLotdyninfo.dynId)).where(*time_conditions)
                    )
                ).scalar() or 0

            # --- 2. data 查询 ---
            # 强制按排序字段走索引（idx_created_at / idx_pub_time），避免优化器误选
            # 「先扫 t_lot_extra_info 再 filesort」的慢路径。反向索引扫描 + 提前终止，
            # 只触碰 LIMIT 所需的少数行，而非全表。
            sort_index = "idx_created_at" if sort_by == "created_at" else "idx_pub_time"

            if is_lot is True:
                # INNER JOIN 直接过滤出 common 抽奖，同时一次拿到 extra_info（避免冗余 EXISTS）
                join_on = and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                )
                data_stmt = (
                    select(TLotdyninfo, TLotExtraInfo)
                    .with_hint(TLotdyninfo, f"FORCE INDEX ({sort_index})")
                    .join(TLotExtraInfo, join_on)
                    .where(*time_conditions)
                    .order_by(order_clause)
                    .offset(offset)
                    .limit(page_size)
                )
            else:
                # is_lot=False / None：LEFT JOIN 取 extra_info（如有），不强制 is_lot=1
                join_on = and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                )
                data_where = list(time_conditions)
                if is_lot is False:
                    data_where.append(~common_is_lot_exists)
                data_stmt = (
                    select(TLotdyninfo, TLotExtraInfo)
                    .with_hint(TLotdyninfo, f"FORCE INDEX ({sort_index})")
                    .outerjoin(TLotExtraInfo, join_on)
                    .where(*data_where)
                    .order_by(order_clause)
                    .offset(offset)
                    .limit(page_size)
                )
            data_res = await session.execute(data_stmt)
            rows = data_res.all()

            items: list[TLotdyninfo] = []
            extra_map: dict[int, TLotExtraInfo] = {}
            for dyn_info, extra_info in rows:
                items.append(dyn_info)
                if extra_info is not None:
                    extra_map[dyn_info.dynId] = extra_info

            return items, total, extra_map

    async def get_active_lot_dyn_ids(self, within_days: int = 7) -> list[int]:
        """近 ``within_days`` 天发布且判定为抽奖的第三方动态 dynId 列表。

        第三方动态没有 status 字段，沿用列表接口默认的「发布时间近似判断开奖
        状态」口径（超过 7 天大概率已开奖），供热门榜过滤已开奖动态。
        """
        since = datetime.fromtimestamp(int(time.time()) - within_days * 86400)
        async with self.async_session() as session:
            rows = (
                await session.execute(
                    select(TLotdyninfo.dynId)
                    .join(
                        TLotExtraInfo,
                        and_(
                            TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                            TLotExtraInfo.lot_type == "common",
                            TLotExtraInfo.is_lot == 1,
                        ),
                    )
                    .where(TLotdyninfo.pubTime >= since)
                )
            ).scalars().all()
        return [int(i) for i in rows if i is not None]

    # region 第三方抽奖奖品缓存（已并入 t_lot_extra_info）

    # region 大奖SVM判断结果子表
    @log_sql_retry_wrapper()
    async def save_extra_info(
        self,
        ref_id: int,
        lot_type: str,
        is_grand_prize: int = 0,
        is_lot: int | None = None,
        need_comment: int | None = None,
        need_repost: int | None = None,
        required_topic_text: str | None = None,
        prize_names: list[str] | None = None,
        lottery_time: str | None = None,
    ) -> None:
        """保存或更新抽奖附加信息（原子 upsert）

        奖品信息（prize_names / lottery_time）已并入本表，统一在此写入，
        不再使用独立的 t_others_lot_info 表。

        :param is_lot: LLM判断是否为抽奖，None 表示不更新该字段
        :param need_comment: 是否需要评论，None 表示不更新该字段
        :param need_repost: 是否需要转发，None 表示不更新该字段
        :param required_topic_text: 转发/评论所需携带的话题文本，None 表示不更新该字段
        :param prize_names: LLM 提取的奖品名称列表，None 表示不更新该字段
        :param lottery_time: LLM 提取的开奖时间字符串，None 表示不更新该字段
        """
        async with self.async_session() as session:
            insert_values = {
                "ref_id": ref_id,
                "lot_type": lot_type,
                "is_grand_prize": is_grand_prize,
            }
            update_values = {
                "is_grand_prize": is_grand_prize,
                "predicted_at": text("CURRENT_TIMESTAMP"),
            }
            if is_lot is not None:
                insert_values["is_lot"] = is_lot
                update_values["is_lot"] = is_lot
            if need_comment is not None:
                insert_values["need_comment"] = need_comment
                update_values["need_comment"] = need_comment
            if need_repost is not None:
                insert_values["need_repost"] = need_repost
                update_values["need_repost"] = need_repost
            if required_topic_text is not None:
                insert_values["required_topic_text"] = required_topic_text
                update_values["required_topic_text"] = required_topic_text
            if prize_names is not None:
                insert_values["prize_names"] = prize_names
                update_values["prize_names"] = prize_names
            if lottery_time is not None:
                insert_values["lottery_time"] = lottery_time
                update_values["lottery_time"] = lottery_time

            stmt = mysql_insert(TLotExtraInfo).values(**insert_values)
            stmt = stmt.on_duplicate_key_update(**update_values)
            await session.execute(stmt)
            await session.commit()

    @log_sql_retry_wrapper()
    async def get_extra_info_by_ref_ids(
        self, ref_ids: list[int], lot_type: str
    ) -> dict[int, int]:
        """批量查询大奖判断结果，返回 {ref_id: is_grand_prize}"""
        if not ref_ids:
            return {}
        async with self.async_session() as session:
            stmt = select(TLotExtraInfo).filter(
                and_(
                    TLotExtraInfo.ref_id.in_(ref_ids),
                    TLotExtraInfo.lot_type == lot_type,
                )
            )
            res = await session.execute(stmt)
            rows = res.scalars().all()
            return {row.ref_id: row.is_grand_prize for row in rows}

    @log_sql_retry_wrapper()
    async def get_extra_info_map_by_ref_ids(
        self, ref_ids: list[int], lot_type: str
    ) -> dict[int, TLotExtraInfo]:
        """批量查询 t_lot_extra_info 完整记录，返回 {ref_id: TLotExtraInfo}"""
        if not ref_ids:
            return {}
        async with self.async_session() as session:
            stmt = select(TLotExtraInfo).filter(
                and_(
                    TLotExtraInfo.ref_id.in_(ref_ids),
                    TLotExtraInfo.lot_type == lot_type,
                )
            )
            res = await session.execute(stmt)
            rows = res.scalars().all()
            return {row.ref_id: row for row in rows}

    @log_sql_retry_wrapper()
    async def get_dyn_info_by_dyn_id(self, dyn_id: int | str) -> TLotdyninfo | None:
        """按 dynId 取单条第三方抽奖动态（2.61.0：供卡片详情页 / 存在性校验使用）。"""
        async with self.async_session() as session:
            stmt = select(TLotdyninfo).filter(TLotdyninfo.dynId == int(dyn_id)).limit(1)
            res = await session.execute(stmt)
            return res.scalars().first()

    @log_sql_retry_wrapper()
    async def get_dyn_info_map_by_dyn_ids(
        self, dyn_ids: list[int]
    ) -> dict[int, TLotdyninfo]:
        """按 dynId 批量取第三方抽奖动态（2.71.0：热门榜卡片回捞，一次 IN 查询）。

        Returns:
            ``{dynId: TLotdyninfo}``；未命中的 dynId 不放入结果。
        """
        ids = [int(i) for i in dict.fromkeys(dyn_ids)]
        if not ids:
            return {}
        async with self.async_session() as session:
            stmt = select(TLotdyninfo).filter(TLotdyninfo.dynId.in_(ids))
            res = await session.execute(stmt)
            rows = res.scalars().all()
            return {int(row.dynId): row for row in rows}

    @log_sql_retry_wrapper()
    async def is_extra_info_exists(self, ref_id: int, lot_type: str) -> bool:
        """检查 biliopusdb 是否已存在该 (ref_id, lot_type) 的提取信息。

        仅判断「是否存在」，不判断时间（与入库队列去重语义一致）。
        奖品信息与附加信息现已统一存放在 t_lot_extra_info，故只需查本表。
        """
        async with self.async_session() as session:
            stmt = (
                select(TLotExtraInfo.ref_id)
                .filter(
                    and_(
                        TLotExtraInfo.ref_id == ref_id,
                        TLotExtraInfo.lot_type == lot_type,
                    )
                )
                .limit(1)
            )
            res = await session.execute(stmt)
            return res.scalars().first() is not None

    @log_sql_retry_wrapper()
    async def get_extra_info_by_ref_id(
        self, ref_id: int, lot_type: str
    ) -> TLotExtraInfo | None:
        """根据 ref_id + lot_type 获取 t_lot_extra_info 完整记录，用于复用已有 LLM 提取结果。"""
        async with self.async_session() as session:
            stmt = (
                select(TLotExtraInfo)
                .filter(
                    and_(
                        TLotExtraInfo.ref_id == ref_id,
                        TLotExtraInfo.lot_type == lot_type,
                    )
                )
                .limit(1)
            )
            res = await session.execute(stmt)
            return res.scalars().first()

    @log_sql_retry_wrapper()
    async def get_ref_ids_without_extra_info(
        self, lot_type: str, limit: int = 5000
    ) -> list[int]:
        """查询未做过SVM判断的记录ID列表（用于手动回填脚本）
        limit=0 表示不限制数量，查询全部记录"""
        async with self.async_session() as session:
            # 找出所有有内容的动态dynId，排除已有extra_info的
            if lot_type == "common":
                subq = select(TLotExtraInfo.ref_id).filter(
                    TLotExtraInfo.lot_type == "common"
                )
                stmt = select(TLotdyninfo.dynId).filter(
                    and_(
                        TLotdyninfo.dynContent.isnot(None),
                        TLotdyninfo.dynContent != "",
                        TLotdyninfo.dynId.notin_(subq),
                    )
                )
                if limit > 0:
                    stmt = stmt.limit(limit)
            else:
                return []  # 其他类型暂不支持批量查询
            res = await session.execute(stmt)
            return [row[0] for row in res.all()]

    @log_sql_retry_wrapper()
    async def get_all_common_lot_dyn_ids(self, limit: int = 10000) -> list[int]:
        """获取所有抽奖动态的dynId（用于全量判断脚本）
        limit=0 表示不限制数量，查询全部记录"""
        async with self.async_session() as session:
            stmt = select(TLotdyninfo.dynId).filter(
                and_(
                    self._is_lot_condition(),
                    TLotdyninfo.dynContent.isnot(None),
                    TLotdyninfo.dynContent != "",
                )
            )
            if limit > 0:
                stmt = stmt.limit(limit)
            res = await session.execute(stmt)
            return [row[0] for row in res.all()]

    @log_sql_retry_wrapper()
    async def get_dyn_info_batch(self, dyn_ids: list[int]) -> dict[int, str]:
        """批量获取动态内容，返回 {dynId: dynContent}"""
        if not dyn_ids:
            return {}
        async with self.async_session() as session:
            stmt = select(TLotdyninfo.dynId, TLotdyninfo.dynContent).filter(
                TLotdyninfo.dynId.in_(dyn_ids)
            )
            res = await session.execute(stmt)
            rows = res.all()
            return {row[0]: row[1] for row in rows if row[1]}

    @staticmethod
    def _exclude_lotdata_condition():
        """排除已收录进 ``dyndetail.lotdata`` 的动态，避免与官方/预约/充电统计重复。

        用轻量 ``table()`` 而非导入 dyndetail 的 ORM 模型，跨库反查 ``business_id``
        （lotdata 有 ``UQ_business_id`` 唯一索引；官方/预约/充电抽奖在 lotdata 侧
        另有 official/reserve/charge 统计）。
        """
        lotdata_table = table(
            "lotdata",
            column("business_id", BigInteger),
            schema="dyndetail",
        )
        return (
            ~exists()
            .where(lotdata_table.c.business_id == TLotdyninfo.dynId)
            .correlate(TLotdyninfo)
        )

    @log_sql_retry_wrapper()
    async def get_others_lot_summary(
        self,
        *,
        yesterday_start: datetime,
        prev_day_start: datetime,
        today_start: datetime,
        week_start: datetime,
        month_start: datetime,
    ) -> dict:
        """第三方动态抽奖统计：总量 + 昨日/前日/本周/本月新增。

        口径与 ``get_others_lot_daily_new_trend`` 对齐：
        - ``total``：``t_lot_extra_info`` 中 ``lot_type='common' AND is_lot=1`` 的数量
          （走 ``idx_lot_type_is_lot`` 索引 count，与第三方抽奖列表默认 total 一致）；
        - 各时间窗新增：只统计真正的抽奖动态（common is_lot=1），排除官方 / 预约 /
          充电抽奖及已收录进 ``dyndetail.lotdata`` 的动态，避免与 lotdata 行重复，
          按 ``created_at``（首次入库时间）落入窗口统计，``COUNT(DISTINCT dynId)`` 去重。
        """
        total = (
            select(func.count())
            .select_from(TLotExtraInfo)
            .where(
                TLotExtraInfo.lot_type == "common",
                TLotExtraInfo.is_lot == 1,
            )
        )

        def _window_count(start: datetime, end: datetime | None = None):
            conditions = [TLotdyninfo.created_at >= start]
            if end is not None:
                conditions.append(TLotdyninfo.created_at < end)
            return func.count(
                func.distinct(
                    case((and_(*conditions), TLotdyninfo.dynId))
                )
            )

        # 窗口起点取最早的一个（月初可能晚于前日/昨日）
        scan_start = min(prev_day_start, yesterday_start, week_start, month_start)
        windows_stmt = (
            select(
                _window_count(prev_day_start, yesterday_start).label("new_prev_day"),
                _window_count(yesterday_start, today_start).label("new_yesterday"),
                _window_count(week_start).label("new_this_week"),
                _window_count(month_start).label("new_this_month"),
            )
            .select_from(TLotdyninfo)
            .join(
                TLotExtraInfo,
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                ),
            )
            .where(
                TLotdyninfo.created_at >= scan_start,
                self._exclude_official_lot_condition(),
                self._exclude_lotdata_condition(),
            )
        )
        async with self.async_session() as session:
            total_rows = int((await session.execute(total)).scalar() or 0)
            res = await session.execute(windows_stmt)
            row = res.mappings().first() or {}
        return {
            "total": total_rows,
            "new_prev_day": int(row.get("new_prev_day") or 0),
            "new_yesterday": int(row.get("new_yesterday") or 0),
            "new_this_week": int(row.get("new_this_week") or 0),
            "new_this_month": int(row.get("new_this_month") or 0),
        }

    @log_sql_retry_wrapper()
    async def get_others_lot_daily_new_trend(
        self, start_dt: datetime
    ) -> list[tuple[str, int]]:
        """第三方抽奖动态近 N 天每日新增：返回 (日期字符串 YYYY-MM-DD, 数量)。

        口径：
        - 只统计真正的抽奖动态：`t_lot_extra_info` 中 `lot_type='common' AND is_lot=1`
          （非抽奖动态、仅作转发来源标记的源动态都不计入）；
        - 排除官方 / 预约 / 充电抽奖（`officialLotType` 为这三类之一），并反查
          `dyndetail.lotdata.business_id` 排除已收录进 lotdata 的动态：它们已由
          lotdata 侧的 official/reserve/charge 三条趋势统计，避免同一动态重复计入；
        - 按 `created_at`（首次入库时间，重复 merge 不刷新）分天，
          `COUNT(DISTINCT dynId)` 保证同一动态只计一次、跨天不重复。
        """
        day_expr = func.date_format(TLotdyninfo.created_at, "%Y-%m-%d")
        stmt = (
            select(
                day_expr.label("d"),
                func.count(func.distinct(TLotdyninfo.dynId)),
            )
            .join(
                TLotExtraInfo,
                and_(
                    TLotExtraInfo.ref_id == TLotdyninfo.dynId,
                    TLotExtraInfo.lot_type == "common",
                    TLotExtraInfo.is_lot == 1,
                ),
            )
            .where(
                TLotdyninfo.created_at >= start_dt,
                self._exclude_official_lot_condition(),
                self._exclude_lotdata_condition(),
            )
            .group_by(day_expr)
        )
        async with self.async_session() as session:
            res = await session.execute(stmt)
            return [(str(row[0]), int(row[1])) for row in res.all()]

    # endregion


get_other_lot_redis_manager = GetOtherLotRedisManager()

SqlHelper = __SqlHelper()

if __name__ == "__main__":

    async def __test__():
        result = await SqlHelper.getLatestLotDynInfoByUidList(
            [3546740766541963, 114514]
        )
        print(result)

    asyncio.run(__test__())
