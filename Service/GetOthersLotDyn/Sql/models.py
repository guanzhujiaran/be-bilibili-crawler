from typing import List, Optional

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Float,
    ForeignKeyConstraint,
    Index,
    Integer,
    JSON,
    String,
    TIMESTAMP,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.mysql import TINYINT
from sqlalchemy.orm import Mapped, declarative_base, mapped_column, relationship
from sqlalchemy.orm.base import Mapped

Base = declarative_base()


class TLotmaininfo(Base):
    __tablename__ = "t_lotmaininfo"
    __table_args__ = (Index("lotRound_id", "lotRound_id", unique=True),)

    id = mapped_column(Integer, primary_key=True)
    lotRound_id = mapped_column(Integer)
    allNum = mapped_column(Integer, comment="需要去检查的抽奖动态数量")
    lotNum = mapped_column(Integer, comment="检查完成之后的总共的抽奖数量")
    uselessNum = mapped_column(Integer)
    isRoundFinished = mapped_column(TINYINT(1))
    # ===== 源池新鲜度指标（每个轮次一行，用于对比基线 / 调优）=====
    newOrigNum = mapped_column(
        Integer, comment="本轮去重后首次入库的原动态数量（new_orig）"
    )
    dupRatio = mapped_column(
        Float, comment="本轮重复率：1 - new_orig / 去重 orig 数（0~1）"
    )
    avgLagHours = mapped_column(
        Float, comment="本轮新入库抽奖动态的「发布→收录」平均滞后（小时）"
    )
    created_at = mapped_column(TIMESTAMP, server_default=text("(now())"))
    updated_at = mapped_column(
        TIMESTAMP, server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP")
    )

    t_lotdyninfo: Mapped[List["TLotdyninfo"]] = relationship(
        "TLotdyninfo", uselist=True, back_populates="dynLotRound"
    )
    t_lotuserspaceresp: Mapped[List["TLotuserspaceresp"]] = relationship(
        "TLotuserspaceresp", uselist=True, back_populates="dynLotRound"
    )


class TLotuserinfo(Base):
    __tablename__ = "t_lotuserinfo"

    uid = mapped_column(BigInteger, primary_key=True)
    uname = mapped_column(Text)
    updateNum = mapped_column(Integer)
    updatetime = mapped_column(DateTime)
    isUserSpaceFinished = mapped_column(Integer)
    offset = mapped_column(
        BigInteger,
        comment="保存每一次循环之后的offset，如果中途推出了，从这个offset接着获取",
    )
    latestFinishedOffset = mapped_column(
        BigInteger, comment="最后一次获取结束时候的offset，作为判断是否获取重复的标准"
    )
    isPubLotUser = mapped_column(
        TINYINT(1),
        comment="0：要获取的抽奖用户的空间数据（判断这个抽奖号是否活跃的重要标志）\r\n1：发布抽奖用户的空间数据（不重要）",
    )
    created_at = mapped_column(TIMESTAMP, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = mapped_column(
        TIMESTAMP, server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP")
    )

    t_lotuserspaceresp: Mapped[List["TLotuserspaceresp"]] = relationship(
        "TLotuserspaceresp", uselist=True, back_populates="t_lotuserinfo"
    )


class TRiddynid(Base):
    __tablename__ = "t_riddynid"

    dynamic_id = mapped_column(BigInteger, primary_key=True)
    rid = mapped_column(BigInteger)
    dynamic_type = mapped_column(TINYINT)


class TLotdyninfo(Base):
    __tablename__ = "t_lotdyninfo"
    __table_args__ = (
        ForeignKeyConstraint(
            ["dynLotRound_id"],
            ["t_lotmaininfo.lotRound_id"],
            name="t_lotdyninfo_ibfk_1",
        ),
        Index("dynLotRound_id", "dynLotRound_id"),
        Index("idx_created_at", "created_at"),
        Index("idx_pub_time", "pubTime"),
        Index("idx_up_uid_dyn_id", "up_uid", "dynId"),
    )

    dynId = mapped_column(BigInteger, primary_key=True, server_default=text("(0)"))
    dynamicUrl = mapped_column(Text)
    authorName = mapped_column(Text)
    up_uid = mapped_column(BigInteger)
    pubTime = mapped_column(DateTime)
    dynContent = mapped_column(Text)
    commentCount = mapped_column(Integer)
    repostCount = mapped_column(Integer)
    likeCount = mapped_column(Integer)
    officialLotType = mapped_column(Text)
    officialLotId = mapped_column(Text)
    isOfficialAccount = mapped_column(TINYINT(1))
    dynLotRound_id = mapped_column(Integer)
    # none_as_null=True：Python None 落库为 SQL NULL（而不是 JSON 'null'）。
    # 拆表后主表这列常态是 NULL，迁移/回填脚本都靠 ``IS NULL`` 判断，必须区分。
    rawJsonStr = mapped_column(JSON(none_as_null=True))
    created_at = mapped_column(TIMESTAMP, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = mapped_column(
        TIMESTAMP, server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP")
    )

    dynLotRound: Mapped[Optional["TLotmaininfo"]] = relationship(
        "TLotmaininfo", back_populates="t_lotdyninfo"
    )


class TLotdyninfoRaw(Base):
    """`t_lotdyninfo.rawJsonStr` 的垂直拆分表。

    原始动态 JSON 单行约 8KB，占 `t_lotdyninfo` 数据量的 95% 以上；而业务只按
    dynId 点查（爬取去重缓存 / 从高互动动态的评论里挖用户），从不参与列表和统计。
    拆出来后主表只留元数据，汇总聚合不再被 6GB 大字段挤出 buffer pool。
    """

    __tablename__ = "t_lotdyninfo_raw"
    __table_args__ = (Index("idx_created_at", "created_at"),)

    dynId = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    rawJsonStr = mapped_column(JSON)
    created_at = mapped_column(TIMESTAMP, server_default=text("CURRENT_TIMESTAMP"))


class TLotuserspaceresp(Base):
    __tablename__ = "t_lotuserspaceresp"
    __table_args__ = (
        ForeignKeyConstraint(
            ["dynLotRound_id"],
            ["t_lotmaininfo.lotRound_id"],
            name="FK_t_lotuserspaceresp_t_lotmaininfo",
        ),
        ForeignKeyConstraint(
            ["spaceUid"], ["t_lotuserinfo.uid"], name="t_lotuserspaceresp_ibfk_1"
        ),
        Index("FK_t_lotuserspaceresp_t_lotmaininfo", "dynLotRound_id"),
        Index("spaceUid", "spaceUid"),
    )

    spaceOffset = mapped_column(
        BigInteger, primary_key=True, server_default=text("(0)")
    )
    spaceUid = mapped_column(BigInteger)
    spaceRespJson = mapped_column(JSON)
    dynLotRound_id = mapped_column(Integer)

    dynLotRound: Mapped[Optional["TLotmaininfo"]] = relationship(
        "TLotmaininfo", back_populates="t_lotuserspaceresp"
    )
    t_lotuserinfo: Mapped[Optional["TLotuserinfo"]] = relationship(
        "TLotuserinfo", back_populates="t_lotuserspaceresp"
    )


class TLotExtraInfo(Base):
    """抽奖附加信息表（biliopusdb） — 存储 LLM 提取的全部额外信息，独立于原有表。

    与 dyndetail 的 t_lot_extra_info（对应 GrpcModule/models.LotExtraInfo）不同：
    本表服务于普通/第三方抽奖，抽奖方式（is_lot / need_comment / need_repost）需由 LLM
    动态提取并落库；而 dyndetail 的官方抽奖抽奖方式已由 lotdata.business_type 固定，
    无需落库，因此 dyndetail 已移除这三列，仅依赖响应中的 computed_field property 实时计算。

    原先分散在 t_others_lot_info（奖品名/开奖时间）的信息，已统一合并到本表，
    通过 (ref_id, lot_type) 唯一约束关联原始记录（普通抽奖 ref_id=dynId, lot_type='common'）。
    """

    __tablename__ = "t_lot_extra_info"
    __table_args__ = (
        Index("idx_ref_id_type", "ref_id", "lot_type", unique=True),
        Index("idx_lot_type_is_lot", "lot_type", "is_lot"),
    )

    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    ref_id = mapped_column(
        BigInteger, nullable=False, comment="关联原始记录的ID (dynId/business_id/sid)"
    )
    lot_type = mapped_column(
        String(32), nullable=False, comment="抽奖类型: common/reserve/official/charge"
    )
    is_lot = mapped_column(
        TINYINT(1), nullable=False, default=0, comment="LLM判断是否为抽奖: 1-是, 0-否"
    )
    is_grand_prize = mapped_column(
        TINYINT(1), nullable=False, default=0, comment="是否大奖: 1-是, 0-否"
    )
    need_comment = mapped_column(
        TINYINT(1), nullable=False, default=0, comment="是否需要评论: 1-是, 0-否"
    )
    need_repost = mapped_column(
        TINYINT(1), nullable=False, default=0, comment="是否需要转发: 1-是, 0-否"
    )
    required_topic_text = mapped_column(
        Text, comment="转发/评论所需携带的话题文本，如 #抽奖#"
    )
    prize_names = mapped_column(JSON, nullable=True, comment="LLM 提取的奖品名称列表")
    lottery_time = mapped_column(
        Text, nullable=True, comment="LLM 提取的开奖时间字符串"
    )
    predicted_at = mapped_column(
        TIMESTAMP,
        server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
        comment="LLM判断时间",
    )
    created_at = mapped_column(TIMESTAMP, server_default=text("CURRENT_TIMESTAMP"))


class TLiveLottery(Base):
    """直播抽奖表（biliopusdb） — 按「抽奖类型 + 抽奖 id」唯一保存。

    抽奖 id 来源：
    - 金宝箱：``activity_id``
    - 天选时刻：``LiveAnchorLottery.id``
    - 普通红包：``LiveRoomRedPacketLotteryInfo.id``
    - 人气红包：``lot_id``

    ``id`` 自增主键只服务冷归档的 keyset 分页；业务唯一性由
    ``(lottery_type, lottery_id)`` 保证。``first_seen_at`` 是冷归档切分字段，
    upsert 时不允许更新，否则冷热分片会随采集漂移。
    """

    __tablename__ = "t_live_lottery"
    __table_args__ = (
        UniqueConstraint(
            "lottery_type", "lottery_id", name="uk_live_lottery_type_id"
        ),
        Index("idx_live_lottery_first_seen_at", "first_seen_at"),
        Index("idx_live_lottery_room_id", "room_id"),
    )

    id = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    lottery_type = mapped_column(
        String(32), nullable=False, comment="gold_box/anchor/red_pocket/popular_red_pocket"
    )
    lottery_id = mapped_column(BigInteger, nullable=False, comment="抽奖 id")
    room_id = mapped_column(
        BigInteger, nullable=False, server_default=text("0"), comment="直播间 id"
    )
    title = mapped_column(Text, comment="金宝箱标题 / 天选奖品名")
    status = mapped_column(Integer, server_default=text("0"), comment="抽奖状态")
    start_time = mapped_column(
        BigInteger, server_default=text("0"), comment="开始时间（秒级时间戳，未知=0）"
    )
    end_time = mapped_column(
        BigInteger, server_default=text("0"), comment="结束时间（秒级时间戳，未知=0）"
    )
    gift_id = mapped_column(BigInteger, server_default=text("0"))
    gift_name = mapped_column(Text)
    award_name = mapped_column(Text)
    sender_uid = mapped_column(BigInteger, server_default=text("0"))
    sender_name = mapped_column(Text)
    raw_json = mapped_column(
        JSON(none_as_null=True), comment="该抽奖条目的完整模型 JSON"
    )
    first_seen_at = mapped_column(
        TIMESTAMP,
        server_default=text("CURRENT_TIMESTAMP"),
        comment="首次入库时间（冷归档切分字段，upsert 不更新）",
    )
    last_seen_at = mapped_column(
        TIMESTAMP,
        server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
        comment="最近一次采集时间",
    )
