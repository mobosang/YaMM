import re
from asyncio import sleep
from dataclasses import dataclass
from posixpath import basename
from threading import Lock
from time import monotonic_ns
from urllib.parse import urlsplit

import grpc
from google.protobuf.message import DecodeError
from google.protobuf.empty_pb2 import Empty

from . import cd2_pb2 as wire
from .store import DEFAULT_GUANGYA_MOUNT


GUANGYA_ERROR_166 = re.compile(r'(?<!\d)166(?!\d)')
# Pace GetSubFiles across scans because each scan opens its own CD2 client.
GUANGYA_LIST_INTERVAL_NS = 1_000_000_000 // 5
_guangya_list_lock = Lock()
_next_guangya_list_ns = 0


async def _wait_for_guangya_list_slot():
    global _next_guangya_list_ns
    while True:
        with _guangya_list_lock:
            now = monotonic_ns()
            delay = _next_guangya_list_ns - now
            if delay <= 0:
                _next_guangya_list_ns = now + GUANGYA_LIST_INTERVAL_NS
                return
        await sleep(delay / 1_000_000_000)


def _clean_detail(value):
    if not isinstance(value, str):
        return ''
    cleaned = ''.join(ch for ch in value.strip() if ord(ch) >= 32 and ord(ch) != 127)
    return cleaned[:200]


def _extract_upstream_code(detail):
    return 166 if detail and GUANGYA_ERROR_166.search(detail) else None


class DriveError(Exception):
    def __init__(self, message, *, operation='', grpc_code='', detail='', upstream_code=None):
        super().__init__(message)
        self.operation = operation
        self.grpc_code = grpc_code
        self.detail = detail
        self.upstream_code = upstream_code

    @property
    def is_name_rejected(self):
        return self.upstream_code == 166 and self.operation in ('CreateFolder', 'RenameFile')


def path_segment(value):
    if (not isinstance(value, str) or not value or value in ('.', '..')
            or '/' in value or '\\' in value or any(ord(c) < 32 for c in value)):
        raise ValueError('CD2 路径包含无效的文件或目录名')
    return value


def drive_path(value):
    value = value.strip().rstrip('/')
    if not value.startswith('/'):
        raise ValueError('请填写从 CD2 网盘名称开始的绝对路径')
    for name in value[1:].split('/'):
        path_segment(name)
    return value


def cd2_address(value):
    parsed = urlsplit(value.strip())
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username
            or parsed.password or parsed.path not in ('', '/') or parsed.query or parsed.fragment):
        raise ValueError('CD2 地址应为 HTTP 或 HTTPS 服务地址')
    host = f'[{parsed.hostname}]' if ':' in parsed.hostname else parsed.hostname
    port = parsed.port or (443 if parsed.scheme == 'https' else 19798)
    return f'{parsed.scheme}://{host}:{port}'


@dataclass(frozen=True)
class Entry:
    path: str
    id: str
    directory: bool = False
    size: int = 0
    modified: str = ''
    read_only: bool = False
    account: str = ''
    optical_hash: tuple[int, str] | None = None

    @property
    def name(self):
        return basename(self.path)

    @property
    def fingerprint(self):
        return self.id, self.size, self.modified


class CD2:
    def __init__(self, address, token, *, guangya_mount=DEFAULT_GUANGYA_MOUNT):
        self.address = cd2_address(address)
        self.guangya_mount = guangya_mount
        parsed = urlsplit(self.address)
        options = [('grpc.enable_retries', 0), ('grpc.enable_http_proxy', 0)]
        self.channel = (grpc.aio.secure_channel(parsed.netloc, grpc.ssl_channel_credentials(), options=options)
                        if parsed.scheme == 'https' else grpc.aio.insecure_channel(parsed.netloc, options=options))
        self.metadata = (('authorization', f'Bearer {token}'),)
        self.directory_bytes = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        await self.channel.close()

    def method(self, name, reply, stream=False):
        channel_method = self.channel.unary_stream if stream else self.channel.unary_unary
        return channel_method('/clouddrive.CloudDriveFileSrv/' + name,
                              request_serializer=lambda message: message.SerializeToString(),
                              response_deserializer=reply.FromString)

    @staticmethod
    def rpc_error(error, operation=''):
        code = error.code()
        detail = _clean_detail(error.details() if hasattr(error, 'details') else '')
        upstream_code = _extract_upstream_code(detail)
        if code in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
            return DriveError('CD2 令牌无效或缺少目录权限', operation=operation, grpc_code=code.name, detail=detail)
        if code == grpc.StatusCode.UNIMPLEMENTED:
            return DriveError('当前 CD2 版本不支持所需的文件操作', operation=operation, grpc_code=code.name, detail=detail)
        if upstream_code == 166 and operation in ('CreateFolder', 'RenameFile'):
            return DriveError(
                f'CD2 {operation} 被光鸭拒绝（166：{detail or "名称不可用，请更换后重试"}）',
                operation=operation, grpc_code=code.name, detail=detail, upstream_code=166,
            )
        if detail and operation:
            return DriveError(
                f'CD2 {operation} 未成功（{code.name}：{detail}）',
                operation=operation, grpc_code=code.name, detail=detail, upstream_code=upstream_code,
            )
        return DriveError(
            f'CD2 请求未成功（{code.name}）',
            operation=operation, grpc_code=code.name, detail=detail, upstream_code=upstream_code,
        )

    async def unary(self, name, request, reply, timeout=15):
        try:
            return await self.method(name, reply)(request, metadata=self.metadata, timeout=timeout)
        except grpc.aio.AioRpcError as error:
            if name == 'FindFileByPath' and error.code() == grpc.StatusCode.NOT_FOUND:
                return None
            if name == 'GetDownloadFileList' and error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
                raise DriveError('CD2 令牌无法查看传输任务，请在流量设置中填写有任务查看权限的令牌', operation=name) from None
            raise self.rpc_error(error, operation=name) from None
        except DecodeError:
            raise DriveError('CD2 返回的数据格式无法识别', operation=name) from None

    @staticmethod
    def entry(row, path):
        if row.fullPathName and row.fullPathName.rstrip('/') != path:
            raise DriveError('CD2 返回的文件路径与请求不一致')
        directory = row.isDirectory or row.fileType == wire.CloudDriveFile.Directory
        if not row.id or row.isForbidden or row.fileType == wire.CloudDriveFile.Other:
            return None
        stamp = row.writeTime.ToJsonString() if row.HasField('writeTime') else ''
        optical_hash = None
        if not directory and row.CloudAPI.name.strip().casefold() in ('光鸭云盘', 'guangyapan'):
            for kind in (wire.CloudDriveFile.Sha1, wire.CloudDriveFile.PikPakSha1):
                digest = row.fileHashes.get(kind, '').strip().lower()
                if re.fullmatch(r'[0-9a-f]{40}', digest) and digest != '0' * 40:
                    optical_hash = (kind, digest)
                    break
        return Entry(path, row.id, directory, row.size, stamp,
                     row.readOnly or row.CloudAPI.readOnly, row.CloudAPI.userName, optical_hash)

    async def children(self, path, refresh=False):
        request = wire.ListSubFileRequest(path=path, forceRefresh=refresh, checkExpires=True)
        reader = self.method('GetSubFiles', wire.SubFilesReply, stream=True)
        if path == self.guangya_mount or path.startswith(self.guangya_mount + '/'):
            await _wait_for_guangya_list_slot()
        try:
            result = []
            async for response in reader(request, metadata=self.metadata, timeout=30):
                self.directory_bytes += response.ByteSize()
                for row in response.subFiles:
                    entry = self.entry(row, path + '/' + path_segment(row.name))
                    if entry is not None:
                        result.append(entry)
            return result
        except grpc.aio.AioRpcError as error:
            raise self.rpc_error(error) from None
        except DecodeError:
            raise DriveError('CD2 返回的目录列表无法识别') from None

    async def stat(self, path):
        row = await self.unary('FindFileByPath', wire.FindFileByPathRequest(path=path), wire.CloudDriveFile)
        if row is not None:
            self.directory_bytes += row.ByteSize()
        return self.entry(row, path) if row is not None else None

    async def downloads(self):
        response = await self.unary('GetDownloadFileList', Empty(), wire.GetDownloadFileListResult, timeout=4)
        return response.downloadFiles

    async def changes(self):
        reader = self.method('PushMessage', wire.CloudDrivePushMessage, stream=True)
        try:
            async for response in reader(Empty(), metadata=self.metadata):
                yield response.fileSystemChange if response.HasField('fileSystemChange') else None
        except grpc.aio.AioRpcError as error:
            if error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
                raise DriveError('CD2 拒绝消息订阅，请检查令牌的「推送消息」权限') from None
            raise self.rpc_error(error) from None
        except DecodeError:
            raise DriveError('CD2 变更通知格式无法识别') from None

    async def download_link(self, path):
        request = wire.GetDownloadUrlPathRequest(path=path, lazy_read=True, get_direct_url=True)
        return await self.unary('GetDownloadUrlPath', request, wire.DownloadUrlPathInfo)

    async def mkdir(self, parent, name):
        response = await self.unary('CreateFolder', wire.CreateFolderRequest(parentPath=parent, folderName=name),
                                    wire.CreateFolderResult)
        if not response.result.success:
            detail = _clean_detail(response.result.errorMessage)
            if _extract_upstream_code(detail) == 166:
                raise DriveError(
                    f'CD2 CreateFolder 被光鸭拒绝（166：{detail}）',
                    operation='CreateFolder', detail=detail, upstream_code=166,
                )
        return response.result.success

    async def move(self, source, destination):
        request = wire.MoveFileRequest(theFilePaths=[source], destPath=destination,
                                       conflictPolicy=wire.MoveFileRequest.Skip, moveAcrossClouds=False)
        return (await self.unary('MoveFile', request, wire.FileOperationResult)).success

    async def rename(self, source, name):
        response = await self.unary('RenameFile', wire.RenameFileRequest(theFilePath=source, newName=name),
                                    wire.FileOperationResult)
        if not response.success:
            detail = _clean_detail(response.errorMessage)
            if _extract_upstream_code(detail) == 166:
                raise DriveError(
                    f'CD2 RenameFile 被光鸭拒绝（166：{detail}）',
                    operation='RenameFile', detail=detail, upstream_code=166,
                )
        return response.success
