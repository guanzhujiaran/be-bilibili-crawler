from bili_common.models import StrEnumAutoDoc
from CONFIG import CONFIG
from Utils.redisTool.RedisManager import RedisManagerBase, redis_client_factory


class CommStorageRedisObj(RedisManagerBase):
    class RedisMap(StrEnumAutoDoc):
        reserve_scrapy_bot_rid_ls = "reserve_scrapy_bot_rid_ls"
        reserve_last_hit_id = "reserve_last_hit_id"

    def __init__(self):
        super().__init__(
            db=CONFIG.database.commStorageRedis.db,
            host=CONFIG.database.commStorageRedis.host,
            port=CONFIG.database.commStorageRedis.port,
        )
        self.redis_pref = self.__class__.__name__

    def to_redis_key(self, key_name: str | RedisMap):
        return f"{self.redis_pref}:{key_name}"

    async def set_val(self, key_name: RedisMap | str, val: str):
        await self._set(self.to_redis_key(key_name), val)

    async def get_val(self, key_name: RedisMap | str) -> str | None:
        return await self._get(self.to_redis_key(key_name))

    async def set_val_with_ttl(
        self, key_name: RedisMap | str, val: str, ttl_seconds: int
    ):
        """写入带过期时间的字符串（复查节流等短期标记）。"""
        return await self._setex(
            self.to_redis_key(key_name), val, max(1, int(ttl_seconds))
        )

    async def del_val(self, key_name: RedisMap | str):
        return await self._del(self.to_redis_key(key_name))

    # region 集合操作（直播抽奖跨轮续爬游标使用）
    async def sadd(self, key_name: RedisMap | str, *values: int | str) -> int:
        """向集合追加成员，返回新增数量。"""
        async with redis_client_factory(pool=self.pool) as r:
            return await r.sadd(self.to_redis_key(key_name), *values)

    async def smembers(self, key_name: RedisMap | str) -> set[str]:
        """读取集合全部成员。"""
        async with redis_client_factory(pool=self.pool) as r:
            return set(await r.smembers(self.to_redis_key(key_name)))

    async def scard(self, key_name: RedisMap | str) -> int:
        """集合成员数量。"""
        async with redis_client_factory(pool=self.pool) as r:
            return await r.scard(self.to_redis_key(key_name))

    async def expire(self, key_name: RedisMap | str, seconds: int) -> bool:
        """刷新集合 TTL。"""
        async with redis_client_factory(pool=self.pool) as r:
            return await r.expire(self.to_redis_key(key_name), max(1, int(seconds)))
    # endregion


comm_storage_redis_obj = CommStorageRedisObj()

if __name__ == "__main__":
    print(comm_storage_redis_obj.redis_pref)
