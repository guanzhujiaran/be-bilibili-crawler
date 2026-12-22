import asyncio
import gzip
import weakref

from google.protobuf.json_format import MessageToDict  # 这是第三方包，不用管
from google.protobuf.message import DecodeError
from httpx import Response

from log.base_log import BiliGrpcApi_logger

#: 进程级 MessageToDict 并发上限（按事件循环隔离，兼容多 loop 的单测）。
#: MessageToDict 是纯 Python 递归转换，即使放进线程仍占 GIL；限制同时在途的
#: 转换数量可避免它和 curl 网络线程一起把 CPU / GIL 打满。
_MESSAGE_TO_DICT_CONCURRENCY = 3
_MESSAGE_TO_DICT_SEMAPHORES: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, asyncio.Semaphore
] = weakref.WeakKeyDictionary()


def _get_message_to_dict_semaphore() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    semaphore = _MESSAGE_TO_DICT_SEMAPHORES.get(loop)
    if semaphore is None:
        semaphore = asyncio.Semaphore(_MESSAGE_TO_DICT_CONCURRENCY)
        _MESSAGE_TO_DICT_SEMAPHORES[loop] = semaphore
    return semaphore


async def message_to_dict_async(msg) -> dict:
    """把 protobuf 响应转 dict 移出事件循环，并限制进程级并发数。

    注意 ``asyncio.to_thread`` 只保证事件循环线程不被整段卡死，纯 Python 的
    ``MessageToDict`` 仍持有 GIL，所以必须配合上面的信号量与并发配置限流。
    """
    async with _get_message_to_dict_semaphore():
        return await asyncio.to_thread(MessageToDict, msg)


async def raw_resp_content_2_dict(
    *, raw_resp: Response, protobuf_msg, is_gzip: bool = True
) -> dict:
    log_func = None
    if is_gzip:
        grpc_msg_decompress: bytes = gzip.decompress(raw_resp.content[5:])
    else:
        grpc_msg_decompress: bytes = raw_resp.content[5:]
    try:
        protobuf_msg.ParseFromString(grpc_msg_decompress)
    except Exception as e:
        if is_gzip:
            raw_content_desc = f"Content hex (gzip, 5-byte prefix stripped): {grpc_msg_decompress.hex()}"
        else:
            raw_content_desc = (
                f"Content hex (5-byte prefix stripped): {grpc_msg_decompress.hex()}"
            )
        resp_dict = await message_to_dict_async(protobuf_msg)
        if resp_dict:
            BiliGrpcApi_logger.warning(
                f"Partial parsing success for URL: {raw_resp.url}. Error: {e}. "
                f"Partially parsed message: {resp_dict}. {raw_content_desc}"
            )
            return resp_dict
        else:
            BiliGrpcApi_logger.error(
                f"Failed to parse gRPC message for URL: {raw_resp.url}. Error: {e}. "
                f"Headers: {raw_resp.headers}. Request body: {raw_resp.request.content!r}. "
                f"Response text: {raw_resp.text}. "
                f"{raw_content_desc}. Full response content hex: {raw_resp.content.hex()}"
            )
            raise DecodeError(f"Failed to parse gRPC message: {e}")
    return await message_to_dict_async(protobuf_msg)
