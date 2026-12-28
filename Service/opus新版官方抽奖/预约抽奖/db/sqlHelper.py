import asyncio
import json
import time
from typing import Callable, Union, Sequence
from urllib import parse
from urllib.parse import urlparse

from sqlalchemy import inspect, select, and_, func
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy.orm import InstrumentedAttribute

from CONFIG import CONFIG
from dao.base.sqlHelperBase import SqlHelperBase
from log.base_log import reserve_lot_logger
from Service.MQ.base.MQClient.BiliLotDataPublisher import BiliLotDataPublisher
from Service.opus新版官方抽奖.预约抽奖.db.models import (
    TReserveRoundInfo,
    TUpReserveRelationInfo,
)
from Utils.推送.PushMe import a_push_error

lock = asyncio.Lock()

# 预约「不可参与」的状态值：state 命中这些值表示已取消 / 已失效 / 已开奖。
# 必须与 Service/lottery_database/bili_lotterty.py 的 _RESERVE_INVALID_STATES 保持一致，
# 两处分别决定「返回给前端的 available 字段」与「查询时的过滤口径」。
_RESERVE_INVALID_STATES: tuple[int, ...] = (-100, -300, -110, 150)


def lock_wrapper(func: Callable) -> Callable:
    async def wrapper(*args, **kwargs):
        while 1:
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                # 无限重试：日志必须写清是哪个方法、什么错、多久后重试，
                # 否则只知道「出错了」而不知道该数据库操作是谁触发的。
                reserve_lot_logger.exception(
                    f"数据库操作失败，3 秒后重试：函数={getattr(func, '__qualname__', func)!r} "
                    f"错误={type(e).__name__}: {e}"
                )
                await asyncio.sleep(3)

    return wrapper


class _SqlHelper(SqlHelperBase):
    """
    爬虫用预约抽奖数据库操作类
    使用独立的爬虫连接池，限制并发
    """

    def __init__(self, mysql_db_url: str | None = None):
        if mysql_db_url is None:
            mysql_db_url = CONFIG.database.MYSQL.bili_reserve_URI
        super().__init__(mysql_db_url=mysql_db_url, is_crawler=True)
        self.reserve_info_column_names = []

    async def init(self):
        def get_column_name(conn: str) -> list[str]:
            inspector = inspect(conn)
            return inspector.get_columns(TUpReserveRelationInfo.__tablename__)

        async with self.async_session().bind.connect() as connection:
            column_name_dict = await connection.run_sync(get_column_name)
            self.reserve_info_column_names = list(
                map(lambda el: el.get("name"), column_name_dict)
            )

    @staticmethod
    def solve_reserve_resp(resp_dict: dict) -> dict:
        """
        解决预约返回的值
        :param resp_dict:
        :return:
        """
        ret_dict = {}
        for k, v in resp_dict.items():
            if type(v) is dict:
                ret_dict.update(**_SqlHelper.solve_reserve_resp(v))
            elif v is None:
                pass
            else:
                ret_dict.update({k: v})
        return ret_dict

    @lock_wrapper
    async def _add_reserve_info_by_resp_dict(
        self, reserve_info: TUpReserveRelationInfo
    ) -> TUpReserveRelationInfo:
        async with self.async_session() as session:
            async with session.begin():
                return await session.merge(reserve_info)

    async def add_reserve_info_by_resp_dict(
        self, origin_resp_dict: dict, round_id: int | None
    ) -> TUpReserveRelationInfo | None:
        """merge添加预约信息，如果存在就update

        ``data=None``（或空 dict）的响应**直接丢弃、不 merge**：这种行除了 ``ids``
        什么字段都没有，历史上已累计 195.8 万条 null 行 —— 既污染 ``t_up_reserve_relation_info``，
        也让「本轮有效条数 / 连续 0 有效」的统计失真。调用方按「拿不到数据」处理即可。

        merge 语义不变：同一 ``ids`` 重复补跑只更新既有行，不会重复插入。

        :param origin_resp_dict: 预约 relation/info 原始响应（含 ``ids``）
        :param round_id: 本轮 round_id；None 表示不写轮次
        :return: 落库后的行；``data`` 为空时返回 None
        """
        data = origin_resp_dict.get("data")
        if not isinstance(data, dict) or not data:
            reserve_lot_logger.warning(
                f"预约响应 data 为空，不入库：ids={origin_resp_dict.get('ids')} "
                f"code={origin_resp_dict.get('code')} msg={origin_resp_dict.get('msg')}"
            )
            return None
        if not self.reserve_info_column_names:
            await self.init()
        resp_dict = _SqlHelper.solve_reserve_resp(origin_resp_dict)
        new_field = list(
            set(resp_dict.keys()) - set(list(self.reserve_info_column_names))
        )
        if new_field:
            for k in new_field:
                resp_dict.update({"new_field": {k: resp_dict.pop(k)}})
        reserve_info = TUpReserveRelationInfo(**resp_dict)
        if reserve_info.jumpUrl:
            u = urlparse(reserve_info.jumpUrl)
            query_dict = dict(parse.parse_qsl(u.query))
            if query_dict.get("business_id") and query_dict.get("business_type"):
                await BiliLotDataPublisher.pub_official_reserve_charge_lot(
                    business_id=query_dict.get("business_id"),
                    business_type=query_dict.get("business_type"),
                    origin_dynamic_id=str(reserve_info.dynamicId),
                )
            else:
                await a_push_error(
                    subject="运行异常",
                    content=f"预约信息抽奖jumpUrl有问题\n{json.dumps(origin_resp_dict)}",
                )
        reserve_info.raw_JSON = origin_resp_dict
        if round_id:
            reserve_info.reserve_round_id = round_id
        if new_field:
            reserve_info.new_field = str(new_field)
        result = await self._add_reserve_info_by_resp_dict(reserve_info)
        # LLM 大奖判断 → 投递到入库队列（biliopusdb 队列），由消费者异步提取写库
        if result.text and result.ids:
            await BiliLotDataPublisher.pub_prize_extract_from_dyn(
                dyn_id=result.ids,
                dyn_content=result.text,
                lot_type="reserve",
                extra_routing_key="bili_reserve_sqlhelper",
            )
        return result

    @lock_wrapper
    async def get_latest_reserve_round(self, readonly=False) -> TReserveRoundInfo:
        async with self.async_session() as session:
            sql = (
                select(TReserveRoundInfo).order_by(TReserveRoundInfo.id.desc()).limit(1)
            )
            if readonly:
                sql = sql.where(TReserveRoundInfo.is_finished == True)
            result = await session.execute(sql)
            result = result.scalars().first()
            if not result:
                tReserveRoundInfo = TReserveRoundInfo(
                    round_id=1,
                    is_finished=False,
                    round_start_ts=int(time.time()),
                    round_add_num=0,
                    round_lot_num=0,
                )
                await session.merge(tReserveRoundInfo)
                await session.commit()
                return tReserveRoundInfo
            if result.is_finished and not readonly:
                tReserveRoundInfo = TReserveRoundInfo(
                    round_id=result.round_id + 1,
                    is_finished=False,
                    round_start_ts=int(time.time()),
                    round_add_num=0,
                    round_lot_num=0,
                )
                await session.merge(tReserveRoundInfo)
                await session.commit()
                return tReserveRoundInfo
            return result

    @lock_wrapper
    async def get_max_reserve_sid(self) -> int | None:
        """库内已成功入库预约的最大 sid（历史最大命中水位）。

        仅用于 Redis 水位键缺失时初始化游标上限，避免历史上游标被推过头部后
        永远空扫；查不到 / 异常由调用方兜底。
        """
        async with self.async_session() as session:
            # 取真实预约 id（sid），不能用 ids 主键：库里存在 ids 很大但 sid 为空的
            # 历史脏占位行（如 ids=7176799, sid=NULL），会把水位初始化到头部之外。
            sql = select(func.max(TUpReserveRelationInfo.sid)).where(
                TUpReserveRelationInfo.code == 0,
                TUpReserveRelationInfo.sid.is_not(None),
            )
            result = await session.execute(sql)
            value = result.scalar()
            return int(value) if value else None

    @lock_wrapper
    async def get_valid_reserve_sids_in_range(
        self, start_id: int, end_id: int
    ) -> set[int]:
        """区间 ``[start_id, end_id]`` 内库内已有且有效（code=0）的预约 sid 集合。

        走主键 ``ids BETWEEN`` 范围扫描（正常入库行 ``ids == sid``）；供预约爬虫
        尾部空洞回扫剔除已入库记录，避免对老号段重复请求/重复产出任务。
        """
        if int(end_id) < int(start_id):
            return set()
        async with self.async_session() as session:
            sql = select(
                TUpReserveRelationInfo.ids,
                TUpReserveRelationInfo.sid,
            ).where(
                TUpReserveRelationInfo.ids.between(int(start_id), int(end_id)),
                TUpReserveRelationInfo.code == 0,
                TUpReserveRelationInfo.sid.is_not(None),
            )
            result = await session.execute(sql)
            return {
                int(sid if sid is not None else ids)
                for ids, sid in result.all()
            }

    @lock_wrapper
    async def get_reserve_by_ids(self, ids) -> Union[TUpReserveRelationInfo, None]:
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(TUpReserveRelationInfo.ids == ids)
                .order_by(TUpReserveRelationInfo.ids.desc())
                .limit(1)
            )
            result = await session.execute(sql)
            result = result.scalars().first()
            return result

    @lock_wrapper
    async def get_reserve_by_ids_bulk(
        self, ids_list: list[int | str]
    ) -> list[TUpReserveRelationInfo]:
        async with self.async_session() as session:
            # 使用 in_ 方法进行批量查询
            sql = (
                select(TUpReserveRelationInfo)
                .where(TUpReserveRelationInfo.ids.in_(ids_list))
                .order_by(TUpReserveRelationInfo.ids.desc())
            )
            result = await session.execute(sql)
            return result.scalars().all()

    @lock_wrapper
    async def get_reserve_by_dynamic_id(
        self, dynamic_id
    ) -> Union[TUpReserveRelationInfo, None]:
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(TUpReserveRelationInfo.dynamicId == int(dynamic_id))
                .limit(1)
            )
            result = await session.execute(sql)
            result = result.scalars().first()
            return result

    @lock_wrapper
    async def add_reserve_round_info(
        self, tReserveRoundInfo: TReserveRoundInfo
    ) -> TReserveRoundInfo:
        async with self.async_session() as session:
            async with session.begin():
                sql = (
                    select(TReserveRoundInfo)
                    .filter(TReserveRoundInfo.round_id == tReserveRoundInfo.round_id)
                    .order_by(TReserveRoundInfo.round_id.desc())
                    .limit(1)
                )
                result = await session.execute(sql)
                result = result.scalars().first()
                if result:
                    result.is_finished = (
                        tReserveRoundInfo.is_finished
                        if tReserveRoundInfo.is_finished is not None
                        else result.is_finished
                    )
                    result.round_start_ts = (
                        tReserveRoundInfo.round_start_ts
                        if tReserveRoundInfo.round_start_ts is not None
                        else result.round_start_ts
                    )
                    result.round_add_num = (
                        tReserveRoundInfo.round_add_num
                        if tReserveRoundInfo.round_add_num is not None
                        else result.round_add_num
                    )
                    result.round_lot_num = (
                        tReserveRoundInfo.round_lot_num
                        if tReserveRoundInfo.round_lot_num is not None
                        else result.round_lot_num
                    )
                    await session.flush()
                    session.expunge(result)
                    return result
                else:
                    session.add(tReserveRoundInfo)
                    await session.flush()
                    return tReserveRoundInfo

    @lock_wrapper
    async def get_all_reserve_lottery(self) -> Sequence[TUpReserveRelationInfo]:
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(TUpReserveRelationInfo.lotteryType == 1)
                .order_by(TUpReserveRelationInfo.dynamicId.desc())
            )
            result = await session.execute(sql)
            return result.scalars().all()

    @lock_wrapper
    async def get_reserve_lotterys_by_round_id(
        self, round_id: int
    ) -> Sequence[TUpReserveRelationInfo]:
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(
                    and_(
                        TUpReserveRelationInfo.lotteryType == 1,
                        TUpReserveRelationInfo.reserve_round_id == round_id,
                    )
                )
                .order_by(TUpReserveRelationInfo.dynamicId.desc())
            )
            result = await session.execute(sql)
            return result.scalars().all()

    @staticmethod
    def SqlAlchemyObjList2DictList(
        obj_list: list, base_model, exclude_attrs: list[str] = None
    ):
        if exclude_attrs is None:
            exclude_attrs = []
        column_attrs = [
            attr
            for attr in dir(base_model)
            if isinstance(getattr(base_model, attr), InstrumentedAttribute)
        ]
        for i in exclude_attrs:
            if i in column_attrs:
                column_attrs.remove(i)
        ret_list = []
        for obj in obj_list:
            _ = {}
            for k in column_attrs:
                _.update({k: getattr(obj, k)})
            ret_list.append(_)
        return ret_list

    @lock_wrapper
    async def get_all_undrawn_reserve_lottery(self) -> Sequence[TUpReserveRelationInfo]:
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(
                    and_(
                        TUpReserveRelationInfo.lotteryType == 1,
                        TUpReserveRelationInfo.state.notin_([-100, -300, -110, 150]),
                    )
                )
                .order_by(TUpReserveRelationInfo.etime.asc())
            )
            result = await session.execute(sql)
            return result.scalars().all()

    @lock_wrapper
    async def get_all_available_reserve_lotterys(
        self,
    ) -> Sequence[TUpReserveRelationInfo]:
        """
        获取所有有效的预约抽奖信息 （按照etime升序排列
        未超时的
        只抽两天之内的
        :return:
        """
        async with self.async_session() as session:
            sql = (
                select(TUpReserveRelationInfo)
                .filter(
                    and_(
                        TUpReserveRelationInfo.lotteryType == 1,
                        TUpReserveRelationInfo.etime >= int(time.time()),
                        TUpReserveRelationInfo.state.notin_([-100, -300, -110, 150]),
                    )
                )
                .order_by(TUpReserveRelationInfo.etime.asc())
            )
            result = await session.execute(sql)
            return result.scalars().all()

    @lock_wrapper
    async def get_available_reserve_ids(self) -> list[int]:
        """获取仍可参与的预约 id 集合（id 即 lotdata 的 business_id）。

        判定口径与 ``_reserve_available`` 一致：lotteryType=1 的预约、code=0、
        sid 非空、state 非空且未命中失效/已开奖状态、etime 未过期。
        预约关系表与 lotdata 不在同一个库，无法 join，因此只返回 id 供业务层
        以 ``business_id IN (...)`` 下推到 lotdata 查询。
        """
        now_ts = int(time.time())
        async with self.async_session() as session:
            sql = select(TUpReserveRelationInfo.ids).filter(
                and_(
                    TUpReserveRelationInfo.lotteryType == 1,
                    TUpReserveRelationInfo.code == 0,
                    TUpReserveRelationInfo.sid.is_not(None),
                    TUpReserveRelationInfo.state.is_not(None),
                    TUpReserveRelationInfo.state.notin_(_RESERVE_INVALID_STATES),
                    TUpReserveRelationInfo.etime >= now_ts,
                )
            )
            result = await session.execute(sql)
            return [int(x) for x in result.scalars().all()]

    @lock_wrapper
    async def get_all_available_reserve_lotterys_by_time(
        self, limit_time: int, page_number: int = 0, page_size: int = 0
    ) -> tuple[list[TUpReserveRelationInfo], int]:
        """
        获取所有有效的预约抽奖 （按照etime升序排列
        :return:
        """
        if not limit_time:
            and_clause = and_(
                TUpReserveRelationInfo.lotteryType == 1,
                TUpReserveRelationInfo.etime >= int(time.time()),
                TUpReserveRelationInfo.state != -100,  # 失效的预约抽奖
                TUpReserveRelationInfo.state != -300,  # 失效的预约抽奖
                TUpReserveRelationInfo.state != -110,  # 开了的预约抽奖
                TUpReserveRelationInfo.state != 150,  # 开了的预约抽奖
            )
        else:
            and_clause = and_(
                TUpReserveRelationInfo.lotteryType == 1,
                TUpReserveRelationInfo.etime >= int(time.time()),
                TUpReserveRelationInfo.state != -100,  # 失效的预约抽奖
                TUpReserveRelationInfo.state != -300,  # 失效的预约抽奖
                TUpReserveRelationInfo.state != -110,  # 开了的预约抽奖
                TUpReserveRelationInfo.state != 150,  # 开了的预约抽奖
                TUpReserveRelationInfo.etime <= int(time.time()) + limit_time,
            )
        sql = (
            select(TUpReserveRelationInfo)
            .filter(and_clause)
            .order_by(TUpReserveRelationInfo.etime.asc())
        )
        if page_number and page_size:
            offset_value = (page_number - 1) * page_size
            sql = sql.offset(offset_value).limit(page_size)
        else:
            # 未给分页参数时默认 limit 1000，避免全量返回
            sql = sql.limit(1000)
        count_sql = select(func.count(TUpReserveRelationInfo.ids)).filter(and_clause)
        async with self.async_session() as session:
            result = await session.execute(sql)
            count_result = await session.execute(count_sql)
        return result.scalars().all(), count_result.scalars().first()

    @lock_wrapper
    async def get_available_reserve_lottery_total_num(self) -> int:
        """
        获取所有有效的预约抽奖总数
        :return:
        """
        and_clause = and_(
            TUpReserveRelationInfo.lotteryType == 1,
            TUpReserveRelationInfo.etime >= int(time.time()),
            TUpReserveRelationInfo.state != -100,  # 失效的预约抽奖
            TUpReserveRelationInfo.state != -300,  # 失效的预约抽奖
            TUpReserveRelationInfo.state != -110,  # 开了的预约抽奖
            TUpReserveRelationInfo.state != 150,  # 开了的预约抽奖
        )
        sql = select(func.count(TUpReserveRelationInfo.ids)).filter(and_clause)
        async with self.async_session() as session:
            result = await session.execute(sql)
            return result.scalars().first()


bili_reserve_sqlhelper = _SqlHelper()


# region 测试用代码


async def _test_solve_reserve_resp():
    a = await bili_reserve_sqlhelper.get_latest_reserve_round(readonly=True)
    print(a)


# endregion


if __name__ == "__main__":
    asyncio.run(_test_solve_reserve_resp())
    # test()
    # test_solve_reserve_resp()
