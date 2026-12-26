"""Guangya protocol adapter. See docs/INTEGRATION.md for evidence and limits."""
import asyncio
import json
import logging
import time
from collections import Counter, deque
import httpx
from .organizer_metrics import detail_started, sent
from .proxy import validate_http_environment, ProxyConfigError

ACCOUNT = 'https://account.guangyapan.com/v1'
API = 'https://api.guangyapan.com/userres/v1'
DOWNLOAD_API = 'https://api.guangyapan.com/nd.bizuserres.s/v1/get_res_download_url'
COPY_API = 'https://api.guangyapan.com/nd.bizuserres.s/v1/file/copy_file'
CLIENT_ID = 'aMe-8VSlkrbQXpUR'

# Apply the OpenAPI v1.3 §10 budgets to the corresponding native operations.
# The limits are per endpoint and outbound IP. CD2 has its own clock.
GUANGYA_BUDGET = .90
NATIVE_QPS = {
    API + '/file/get_file_list': 5,
    API + '/get_task_status': 5,
    API + '/file/get_file_detail': 2,
    API + '/file/create_dir': 2,
    API + '/file/move_file': 2,
    API + '/file/rename': 2,
    DOWNLOAD_API: 2,
}
# The published table has no numeric equivalent for these operations.
# Count them under fixed names without guessing a quota or recording URLs.
OBSERVED_ONLY = {COPY_API, ACCOUNT + '/auth/token', ACCOUNT + '/auth/device/code',
                 *(API + '/' + path for path in ('file/delete_file', 'get_share_summary',
                   'get_share_access_token', 'get_share_page_files_list', 'restore_share'))}


async def _yield_to_playback():
    """Let foreground requests queued in this loop turn announce themselves."""
    await asyncio.sleep(0)


class _NativeTurn:
    def __init__(self, cloud, url, *, probe, playback, receipt):
        self.cloud = cloud
        self.url = url
        self.starts = cloud._starts_by_url.get(url)
        self.probe = probe
        self.playback = playback
        self.receipt = receipt
        self.ready = asyncio.Event()

    def delay(self, now):
        due = self.cloud._retry_at.get(self.url, 0)
        if not self.starts:
            return max(0, due - now)
        # Rate is measured between starts. No extra pause after the response.
        due = max(due, self.starts[-1] + 1 / (self.starts.maxlen * GUANGYA_BUDGET))
        if len(self.starts) == self.starts.maxlen:
            due = max(due, self.starts[0] + 1)
        return max(0, due - now)


class OperationLock(asyncio.Lock):
    """Expose contention without inspecting asyncio's private waiter list."""
    waiting = 0
    acquisitions = 0

    async def acquire(self):
        self.waiting += 1
        try:
            acquired = await super().acquire()
            self.acquisitions += 1
            return acquired
        finally:
            self.waiting -= 1


class CloudError(Exception):
    def __init__(self, message, retryable=False, login=False):
        super().__init__(message)
        self.retryable = retryable
        self.login = login


class TaskFailed(CloudError):
    """The provider explicitly confirmed a terminal failed transfer."""


def check(body):
    if not isinstance(body, dict):
        raise CloudError('云盘返回格式异常')
    code = body.get('code', 0)
    if body.get('error') or code not in (0, '0', None) or body.get('msg', 'success') not in ('success', '', None, '成功'):
        # Never persist the full provider response: it may contain credentials.
        safe_code = str(body.get('error') or code)[:64]
        if not all(c.isalnum() or c in '_-' for c in safe_code):
            safe_code = 'unknown'
        raise CloudError(f'光鸭接口拒绝请求（{safe_code}），请检查提取码、分享有效性、空间或登录状态')
    return body


class Cloud:
    def __init__(self, store):
        self.store = store
        self.proxy_error = ''
        try:
            validate_http_environment()
            self.http = httpx.AsyncClient(timeout=30, follow_redirects=False, trust_env=True)
        except (ProxyConfigError, ValueError) as error:
            self.proxy_error = str(error) if isinstance(error, ProxyConfigError) else 'HTTP 环境代理配置错误，请检查代理 URL 和 NO_PROXY'
            # Keep WebUI available, but never silently send direct requests.
            self.http = httpx.AsyncClient(timeout=30, follow_redirects=False, trust_env=False)
        self.lock = asyncio.Lock()
        self.request_lock = asyncio.Lock()
        self._receipts = deque()
        self._native_starts = deque()
        self._starts_by_url = {url: deque(maxlen=limit) for url, limit in NATIVE_QPS.items()}
        # One minute of admitted starts. Never retain paths, arguments or tokens.
        self._native_samples = {url: deque() for url in NATIVE_QPS}
        self._detail_starts = deque()
        self._detail_totals = Counter()
        self._inflight = set()
        self._playback = deque()
        self._ordinary = deque()
        self._priority_streak = 0
        self._last_receipt = False
        self.operation_lock = OperationLock()
        self.next_request_at = 0.0
        self._retry_at = {}
        self.history_lock = asyncio.Lock()
        self.history_cache = {}
        self.login_error = self.proxy_error
        self.login_expired = bool(store.get('cloud_login_expired'))
        self.next_notice = 0.0
        self.next_refresh = 0.0
        if self.login_expired:
            self.login_error = '光鸭授权已失效，请重新扫码'

    def _next_turn(self):
        now = time.monotonic()

        def ready(queue):
            return next((turn for turn in queue if not turn.delay(now)), None)

        # A full detail window must not stall a page, a receipt or a player.
        play, receipt, ordinary = map(ready, (self._playback, self._receipts, self._ordinary))
        if play and any(turn and turn.probe for turn in (ordinary, receipt)):
            return play
        if ordinary and self._priority_streak >= 2:
            return ordinary
        if receipt and (not play or not self._last_receipt):
            return receipt
        return play or ordinary

    @property
    def signing_ready_at(self):
        return max(self.next_request_at, self._retry_at.get(DOWNLOAD_API, 0))

    def busy(self):
        return bool(self._ordinary or self._receipts or self._playback or self._inflight
                    or self.request_lock.locked() or self.lock.locked()
                    or self.signing_ready_at > time.monotonic())

    def detail_blocker(self):
        if self._playback or any(t.playback for t in self._inflight):
            return 'native_playback'
        if self._receipts or any(t.receipt for t in self._inflight):
            return 'native_receipt'
        if self.lock.locked():
            return 'auth_refresh'
        if self.signing_ready_at > time.monotonic():
            return 'native_backoff'
        return None

    def native_qps(self):
        cutoff = time.monotonic() - 1
        while self._native_starts and self._native_starts[0] <= cutoff:
            self._native_starts.popleft()
        return len(self._native_starts)

    def _record_start(self, url, started, endpoint_wait, backoff_wait):
        self._native_starts.append(started)
        self.native_qps()
        if url not in NATIVE_QPS and url not in OBSERVED_ONLY:
            return
        samples = self._native_samples.setdefault(url, deque())
        while samples and samples[0][0] <= started - 60:
            samples.popleft()
        qps = 1
        for sample in reversed(samples):
            if sample[0] <= started - 1:
                break
            qps += 1
        samples.append((started, qps, endpoint_wait, backoff_wait))

    def native_rates(self):
        """Rolling rates and accumulated wait of calls started in the last minute."""
        now = time.monotonic()
        rates = {}
        for url, samples in self._native_samples.items():
            limit = NATIVE_QPS.get(url)
            while samples and samples[0][0] <= now - 60:
                samples.popleft()
            if not limit and not samples and self._retry_at.get(url, 0) <= now:
                continue
            rates[url.rsplit('/', 1)[-1]] = dict(
                qps=sum(s[0] > now - 1 for s in samples), limit=limit,
                target=limit * GUANGYA_BUDGET if limit else None, calls=len(samples),
                peak=max((s[1] for s in samples), default=0),
                endpoint_ms=round(sum(s[2] for s in samples) * 1000),
                backoff_ms=round(sum(s[3] for s in samples) * 1000),
                retry_in=max(0, round(max(self.next_request_at, self._retry_at.get(url, 0)) - now)))
        while self._detail_starts and self._detail_starts[0][0] <= now - 60:
            self._detail_starts.popleft()
        rates['get_file_detail'].update(
            sources=dict(Counter(key for _, key in self._detail_starts)),
            source_totals=dict(self._detail_totals))
        return rates

    async def raw(self, url, payload, token='', *, before_send=None, prefetch=False, probe=False):
        if prefetch and self.busy():
            raise CloudError('光鸭忙，已跳过预取')
        queue = self._ordinary
        if url == DOWNLOAD_API and not prefetch and not probe:
            queue = self._playback
        elif url == API + '/get_task_status':
            queue = self._receipts
        turn = _NativeTurn(self, url, probe=probe, playback=queue is self._playback,
                           receipt=queue is self._receipts)
        queue.append(turn)
        endpoint_wait = backoff_wait = 0.
        try:
            if probe or prefetch:
                await _yield_to_playback()
            while True:
                now = time.monotonic()
                delay = max(self.next_request_at - now, turn.delay(now))
                if delay:
                    if prefetch and delay > .45:
                        raise CloudError('光鸭忙，已跳过预取')
                    backoff = max(self.next_request_at, self._retry_at.get(url, 0)) > now
                    await asyncio.sleep(delay)
                    if backoff:
                        backoff_wait += time.monotonic() - now
                    else:
                        endpoint_wait += time.monotonic() - now
                    continue
                if self._next_turn() is not turn:
                    turn.ready.clear()
                    await turn.ready.wait()
                    continue
                async with self.request_lock:
                    # Recheck on admission after any competing start or 429.
                    now = time.monotonic()
                    if self.next_request_at > now or turn.delay(now):
                        continue
                    selected = self._next_turn()
                    if selected is not turn:
                        if selected:
                            selected.ready.set()
                        continue
                if prefetch and (self._playback or self._receipts):
                    raise CloudError('已有播放或回执等待，已跳过预取')
                if before_send is not None:
                    before_send()
                started = time.monotonic()
                if turn.starts is not None:
                    turn.starts.append(started)
                self._record_start(url, started, endpoint_wait, backoff_wait)
                if url == API + '/file/get_file_detail':
                    key = detail_started(payload.get('fileId') if isinstance(payload, dict) else None)
                    while self._detail_starts and self._detail_starts[0][0] <= started - 60:
                        self._detail_starts.popleft()
                    self._detail_starts.append((started, key))
                    self._detail_totals[key] += 1
                self._priority_streak = self._priority_streak + 1 if queue is not self._ordinary and self._ordinary else 0
                if queue is not self._ordinary:
                    self._last_receipt = queue is self._receipts
                self._inflight.add(turn)
                break
        finally:
            queue.remove(turn)
            # Queued peers may now need their own window timer, even when
            # no endpoint is ready. Also hand off on cancellation or veto.
            for pending in (self._playback, self._receipts, self._ordinary):
                for waiting in pending:
                    waiting.ready.set()
        # Do not hold the admission lock across a slow HTTP response.
        try:
            return await self._raw(url, payload, token)
        finally:
            self._inflight.discard(turn)

    async def _raw(self, url, payload, token=''):
        if self.proxy_error:
            raise CloudError(self.proxy_error)
        headers = {'Authorization': f'Bearer {token}'} if token else {}
        sent('native_pages' if url.endswith('/file/get_file_list') else 'native_other')
        response = await self.http.post(url, json=payload, headers=headers)
        if response.status_code == 401:
            raise CloudError('光鸭登录已过期，请重新扫码', login=True)
        if response.status_code == 429 or response.status_code >= 500:
            retry_after = response.headers.get('Retry-After', '')
            cooldown = max(60, min(int(retry_after), 900)) if retry_after.isdigit() else 60
            until = time.monotonic() + cooldown
            if response.status_code == 429:
                self._retry_at[url] = max(self._retry_at.get(url, 0), until)
            else:
                self.next_request_at = max(self.next_request_at, until)
            raise CloudError('光鸭服务繁忙，请稍后重试', retryable=True)
        if response.status_code >= 400:
            # OAuth uses HTTP 400 for authorization_pending; retain only parsed body internally.
            try:
                body = response.json()
                if url.startswith(ACCOUNT) and body.get('error'):
                    return body
            except (ValueError, AttributeError):
                pass
            raise CloudError(f'光鸭请求失败（HTTP {response.status_code}）')
        try:
            return response.json()
        except ValueError:
            raise CloudError('光鸭返回非 JSON 响应，接口可能已变化') from None

    def save_token(self, data, new_session=False):
        if not data.get('access_token') or not data.get('refresh_token'):
            raise CloudError('扫码授权返回缺少令牌')
        value = {**data, 'expires_at': time.time() + int(data.get('expires_in', 3600))}
        if self.store.save_cloud_token(value, new_session) is False:
            self.expire_login()
            raise CloudError(self.login_error, login=True)
        self.login_error = ''
        self.login_expired = False
        self.next_notice = self.next_refresh = 0.0

    def expire_login(self):
        if not self.login_expired:
            self.login_expired = True
            self.login_error = '光鸭授权已失效，请重新扫码'
            self.store.set('cloud_login_expired', True)

    async def check_auth(self, tg):
        token = self.store.get('cloud_token')
        if not token:
            return
        now = time.monotonic()
        if (not self.login_expired and token.get('expires_at', 0) <= time.time() + 300
                and not self.busy() and now >= self.next_refresh):
            self.next_refresh = now + 60
            try:
                await self.token(lead=300)
            except (CloudError, httpx.HTTPError):
                pass  # A transport failure is not evidence of expired authorization.
        if (not self.login_expired or not tg or tg.state != 'connected'
                or time.monotonic() < self.next_notice or self.store.get('cloud_alert_sent')):
            return
        self.next_notice = time.monotonic() + 300
        owner = self.store.get('cloud_cache_owner')
        async with asyncio.timeout(12):
            await tg.client.send_message('me', 'YaMM 光鸭授权已失效。请在「光鸭云盘」使用原账号重新扫码。验证为同一账号后，排队任务将自动继续。')
        if self.login_expired and owner == self.store.get('cloud_cache_owner'):
            self.store.set('cloud_alert_sent', True)

    async def monitor_auth(self, tg):
        while True:
            try:
                await self.check_auth(tg)
            except Exception:
                # Never log provider bodies or Telegram session details.
                logging.getLogger(__name__).warning('光鸭授权检查或通知暂时失败，稍后重试')
            await asyncio.sleep(30)

    async def token(self, force=False, *, lead=60, stale_token=None):
        async with self.lock:
            token = self.store.get('cloud_token')
            if not token:
                raise CloudError('请先扫码登录光鸭云盘', login=True)
            if self.login_expired:
                raise CloudError(self.login_error, login=True)
            # Recheck under the lock after any concurrent refresh has finished.
            if stale_token is not None:
                force = token['access_token'] == stale_token
            if force or token['expires_at'] <= time.time() + lead:
                if not token.get('refresh_token'):
                    self.expire_login()
                    raise CloudError(self.login_error, login=True)
                try:
                    data = await self.raw(ACCOUNT + '/auth/token', {
                        'client_id': CLIENT_ID, 'grant_type': 'refresh_token', 'refresh_token': token['refresh_token']})
                except CloudError as exc:
                    if exc.login:
                        self.expire_login()
                    raise
                if data.get('error') in ('server_error', 'temporarily_unavailable', 'slow_down'):
                    raise CloudError('光鸭续期服务繁忙', retryable=True)
                if data.get('error'):
                    self.expire_login()
                    raise CloudError(self.login_error, login=True)
                self.save_token(data)
                token = self.store.get('cloud_token')
            return token['access_token']

    async def call(self, path, payload):
        owner = self.store.get('cloud_cache_owner') if path == '/restore_share' else None
        return await self._call_url(API + path, payload, owner)

    async def background_read(self, path, payload, owner, *, before_send=None):
        """Owner-bound reads yield to playback, including after a token refresh."""
        if not owner or path not in ('/file/get_file_list', '/file/get_file_detail', '/get_task_status'):
            raise CloudError('光鸭后台查询参数无效')

        def verify():
            if self.store.get('cloud_cache_owner') != owner:
                raise CloudError('光鸭账号已切换，停止后台查询')
            if before_send is not None:
                before_send()

        verify()
        data = await self._call_url(API + path, payload, owner, before_send=verify, probe=True)
        verify()
        return data

    async def download_link(self, file_id, owner, before_send=None, prefetch=False, *, probe=False):
        if not owner or not file_id:
            raise CloudError('缺少光鸭账号或文件 ID')
        result = await self._call_url(DOWNLOAD_API, {'fileId': str(file_id)}, owner,
                                      before_send=before_send, prefetch=prefetch, probe=probe)
        if not isinstance(result, dict) or owner != self.store.get('cloud_cache_owner'):
            raise CloudError('光鸭响应无效或账号已切换')
        return result

    async def _call_url(self, url, payload, owner, *, before_send=None, prefetch=False, probe=False):
        token = await self.token()
        if owner and self.store.get('cloud_cache_owner') != owner:
            raise CloudError('光鸭账号已切换，转存已中止' if url != DOWNLOAD_API else '光鸭账号已切换')
        options = {'before_send': before_send} if before_send is not None else {}
        if prefetch:
            options['prefetch'] = True
        if probe:
            options['probe'] = True
        try:
            body = await self.raw(url, payload, token, **options)
        except CloudError as error:
            if not error.login or prefetch:
                raise
            # Another request may have renewed this session while we waited.
            token = await self.token(stale_token=token)
            if owner and self.store.get('cloud_cache_owner') != owner:
                raise CloudError('光鸭账号已切换，不能重发转存' if url != DOWNLOAD_API else '光鸭账号已切换')
            try:
                body = await self.raw(url, payload, token, **options)
            except CloudError as exc:
                if exc.login and (self.store.get('cloud_token') or {}).get('access_token') == token:
                    self.expire_login()
                raise
        return check(body).get('data')

    async def qr(self):
        return check(await self.raw(ACCOUNT + '/auth/device/code', {'client_id': CLIENT_ID, 'scope': 'user'}))

    async def poll_qr(self, device_code):
        # Use the same lock order as token(): session, then HTTP request.
        async with self.lock:
            body = await self.raw(ACCOUNT + '/auth/token', {
                'client_id': CLIENT_ID, 'grant_type': 'urn:ietf:params:oauth:grant-type:device_code', 'device_code': device_code})
            if body.get('error') in ('authorization_pending', 'slow_down'):
                return body['error']
            check(body)
            self.save_token(body, new_session=True)
            return 'authorized'

    async def pages(self, path, payload, cursor_mode=False, *, verify_parent=False, expected_count=None,
                    directory_owner=None, confirmed_empty_parent=None, on_partial=None):
        if directory_owner is not None and (not directory_owner or path != '/file/get_file_list' or not verify_parent):
            raise CloudError('光鸭目录读取未绑定账号')

        items = []
        seen = set()
        cursor = None
        cursors = set()
        expected_total = None
        for page in range(10000):
            paging = ({'cursor': cursor} if cursor else {}) if cursor_mode else {'page': page}
            request = {**payload, **paging, 'pageSize': 100}
            if directory_owner is None:
                data = await self.call(path, request)
            else:
                data = await self.background_read(path, request, directory_owner)
            if not isinstance(data, dict):
                raise CloudError('文件列表格式异常')
            # Only the non-destructive recovery reader can supply a parent
            # independently verified by file detail. Never relax deletion proofs.
            if (directory_owner and page == 0 and not data and expected_count is None
                    and confirmed_empty_parent and payload['parentId'] == confirmed_empty_parent):
                return []
            if verify_parent:
                # An absent total (even an empty success object) cannot prove
                # a deletion. Stop on the first page if CD2 already disagrees.
                total = data.get('total')
                if isinstance(total, str) and total.isdecimal() and len(total) <= 10:
                    total = int(total)
                if type(total) is not int or total < 0:
                    raise CloudError('光鸭目录缺少可靠的总数')
                if expected_count is not None and total != expected_count:
                    raise CloudError(f'CD2 返回 {expected_count} 条，光鸭原生共 {total} 条')
            rows = data.get('files', data.get('list'))
            # Observed userres empty directory response: {"msg":"success","data":{}}.
            # Also accept explicit zero/null arrays, only for normal directory lists.
            # Unknown non-empty shapes and share/cursor responses still fail closed.
            if rows is None and path == '/file/get_file_list' and not cursor_mode:
                empty_array = ('list' in data and data['list'] is None) or ('files' in data and data['files'] is None)
                total = data.get('total')
                if not data or (not data.get('hasMore') and (total in (0, '0') or (total is None and empty_array))):
                    rows = []
            if not isinstance(rows, list):
                raise CloudError('文件列表字段无法识别，需核对接口')
            if verify_parent:
                # userres omits parentId for direct children of the account root.
                # Never infer a parent for a nested, unbound or conflicting row.
                root = directory_owner is not None and payload['parentId'] == ''
                for row in rows:
                    if not isinstance(row, dict):
                        raise CloudError('光鸭目录成员归属异常')
                    if root and 'parentId' not in row and row.get('fullParentIds', '') in ('', '/'):
                        continue
                    if str(row.get('parentId')) != payload['parentId']:
                        raise CloudError('光鸭目录成员归属异常')
            ids = [str(x.get('id') or x.get('fileId') or '') for x in rows]
            if len(set(ids)) != len(ids) or any(not x or x in seen for x in ids):
                raise CloudError('文件分页返回重复或缺少 ID，已停止以避免漏转存')
            seen.update(ids)
            items.extend(rows)
            if cursor_mode:
                if not data.get('hasMore'):
                    return items
                cursor = data.get('cursor')
                if not cursor or cursor in cursors or not rows:
                    raise CloudError('分页游标异常，已停止以避免漏转存')
                cursors.add(cursor)
            else:
                # A short page must not turn a partial tree into a verified empty directory.
                total = data.get('total')
                if total is not None:
                    if isinstance(total, str) and total.isdecimal():
                        total = int(total)
                    if type(total) is not int or total < 0 or expected_total not in (None, total):
                        raise CloudError('目录分页总数异常，无法完整核对')
                    expected_total = total
                more = data.get('hasMore')
                if more is not None and type(more) is not bool:
                    raise CloudError('目录分页标志异常，无法完整核对')
                finished = len(rows) < 100 or more is False or len(items) == expected_total
                if len(rows) > 100 or (expected_total is not None and len(items) > expected_total):
                    raise CloudError('目录分页数量异常，无法完整核对')
                if finished:
                    if more or expected_total not in (None, len(items)):
                        raise CloudError('目录分页不完整，无法核对全部文件')
                    return items
                if on_partial and directory_owner and on_partial(rows):
                    # Send navigation hints once. Never return a partial inventory.
                    on_partial = None
        raise CloudError('文件列表超过分页上限')

    async def folders(self, parent='', *, directory_owner=None):
        rows = await self.pages('/file/get_file_list', {'parentId': parent},
                                directory_owner=directory_owner, verify_parent=directory_owner is not None)
        return [{'id': str(x.get('id', x.get('fileId'))), 'name': x.get('name', x.get('fileName', '未命名'))}
                for x in rows if x.get('resType') == 2 or x.get('isDir') in (True, 1) or x.get('kind') == 'drive#folder']

    async def directory_is_empty(self, folder_id):
        data = await self.call('/file/get_file_list', {'parentId': folder_id, 'page': 0, 'pageSize': 100})
        if data == {}:
            return True
        if not isinstance(data, dict) or data.get('hasMore') or data.get('total') not in (None, 0, '0'):
            return False
        lists = [data[key] for key in ('files', 'list') if key in data]
        return bool(lists) and all(rows is None or rows == [] for rows in lists)

    async def history_files(self, parent):
        # Only previews may use stale listings. Deletion preflight always reads fresh data.
        async with self.history_lock:
            key = (self.store.get('cloud_cache_owner'), parent)
            cached = self.history_cache.get(key)
            if cached and time.monotonic() - cached[0] < 300:
                return cached[1]
            rows = await self.pages('/file/get_file_list', {'parentId': parent})
            if len(self.history_cache) >= 8:
                self.history_cache.pop(next(iter(self.history_cache)))
            if key[0] != self.store.get('cloud_cache_owner'):
                raise CloudError('光鸭账号已切换，请重新读取目录')
            self.history_cache[key] = (time.monotonic(), rows)
            return rows

    async def share_size(self, share_id):
        data = await self.call('/get_share_summary', {'shareId': share_id, 'needFileNum': False})
        size = data.get('totalFileSize') if isinstance(data, dict) else None
        if isinstance(size, str) and size.isascii() and size.isdigit():
            size = int(size)
        if type(size) is not int or size < 0:
            raise CloudError('无法确认分享总大小，停止转存')
        return size

    async def prepare(self, share_id, code, details=False):
        access = await self.call('/get_share_access_token', {'shareId': share_id, 'code': code})
        if not isinstance(access, dict) or not access.get('accessToken'):
            raise CloudError('分享访问令牌缺失')
        token = access['accessToken']
        rows = await self.pages('/get_share_page_files_list', {'accessToken': token, 'parentId': ''}, cursor_mode=True)
        if not rows:
            raise CloudError('分享中没有可转存的文件')
        names = [str(x.get('fileName') or x.get('name') or '') for x in rows]
        names = [name for name in names if name]
        title = '、'.join(names[:3])[:240]
        if len(names) > 3:
            title += f' 等 {len(names)} 项'
        result = (token, [str(x.get('id', x.get('fileId'))) for x in rows], title)
        return (*result, rows) if details else result

    async def submit(self, access, ids, parent):
        data = await self.call('/restore_share', {'accessToken': access, 'fileIds': ids, 'parentId': parent})
        if not isinstance(data, dict) or not data.get('taskId'):
            raise CloudError('转存响应缺少任务 ID，请核对云盘后再重试')
        return str(data['taskId'])

    async def create_cleanup_folder(self, parent, name):
        data = await self.call('/file/create_dir', {
            'parentId': parent, 'dirName': name, 'failIfNameExist': True})
        if not isinstance(data, dict) or not data.get('fileId'):
            raise CloudError('临时目录创建结果不明，请核对云盘')
        folder = str(data['fileId'])
        if folder == parent:
            raise CloudError('临时目录 ID 异常')
        return folder

    async def simulcast_write(self, action, owner, before_send, *, name='', folder='', file_id=''):
        """One write attempt on the shared clock. An ambiguous receipt is not replayable."""
        if action == 'create' and name.startswith('YaMM-simulcast-') and '/' not in name:
            url, payload = API + '/file/create_dir', {'parentId': '', 'dirName': name, 'failIfNameExist': True}
        elif action == 'copy' and file_id.isdecimal() and folder.isdecimal() and file_id != folder:
            url, payload = COPY_API, {'parentId': folder, 'fileIds': [file_id]}
        elif action == 'recycle' and file_id.isdecimal():
            url, payload = API + '/file/delete_file', {'fileIds': [file_id]}
        else:
            raise CloudError('同播临时文件参数无效')
        return await self._write_once(url, payload, owner, before_send)

    async def recovery_write(self, op, payload, owner, before_send):
        if op not in ('move_file', 'rename', 'create_dir'):
            raise CloudError('光鸭补录操作无效')
        return await self._write_once(API + '/file/' + op, payload, owner, before_send)

    async def _write_once(self, url, payload, owner, before_send):
        # Never send a second mutation on a lost receipt or HTTP 401.
        def verify():
            if not owner or self.store.get('cloud_cache_owner') != owner:
                raise CloudError('光鸭账号已变化')
            before_send()

        token = await self.token()
        body = await self.raw(url, payload, token, before_send=verify, probe=True)
        return check(body).get('data') or {}

    async def cleanup_manifest(self, parent, folder, name, root_verified=False):
        """Read only the normal directory tree; never enumerate the recycle bin."""
        roots = [] if root_verified else await self.folders(parent)
        if not folder or folder == parent or (not root_verified and not any(x['id'] == folder and x['name'] == name for x in roots)):
            raise CloudError('临时目录已移动、改名或不存在，停止自动删除')
        pending, seen, manifest = [folder], {folder}, []
        while pending:
            current = pending.pop()
            rows = await self.pages('/file/get_file_list', {'parentId': current})
            for row in rows:
                fid = str(row.get('fileId') or row.get('id') or '')
                kind = row.get('resType')
                if not fid or fid in seen or kind not in (1, 2) or len(seen) >= 10000:
                    raise CloudError('临时目录内容无法完整核对，停止自动删除')
                seen.add(fid)
                # Only stable identity/content fields, never access tokens or signed URLs.
                manifest.append([current, fid, kind, row.get('fileName', row.get('name')),
                                 row.get('fileSize', row.get('size')), row.get('md5'),
                                 row.get('updateTime'), row.get('modifyTime')])
                if kind == 2:
                    pending.append(fid)
        return json.dumps(sorted(manifest, key=lambda x: x[1]), ensure_ascii=False)

    async def delete_cleanup_folder(self, folder):
        if not folder:
            raise CloudError('缺少待删除目录 ID')
        return await self.delete_cleanup_targets([folder])

    async def delete_cleanup_targets(self, ids, *, expected_owner=None, before_send=None):
        if not ids or any(not isinstance(x, str) or not x for x in ids):
            raise CloudError('缺少待删除目标 ID')
        # Deliberately do not use call(): no automatic retry of this destructive request,
        # including after HTTP 401. A second delete can permanently erase recycled files.
        token = await self.token()

        def check_owner():
            if expected_owner != self.store.get('cloud_cache_owner'):
                raise CloudError('光鸭账号已切换，未提交删除')

        def verify_owner():
            check_owner()
            if before_send:
                before_send()

        options = {}
        if expected_owner is not None:
            # The caller may commit a deletion intent in before_send. Run
            # that callback only once, after all rate and playback waits.
            check_owner()
            options = dict(before_send=verify_owner, probe=True)
        data = check(await self.raw(API + '/file/delete_file', {'fileIds': ids}, token, **options)).get('data')
        if not isinstance(data, dict) or not data.get('taskId'):
            raise CloudError('删除提交结果不明，请手动核对')
        return str(data['taskId'])

    async def task(self, task_id, *, owner=None):
        args = {'taskId': task_id}
        if owner is None:
            data = await self.call('/get_task_status', args)
        else:
            data = await self.background_read('/get_task_status', args, owner)
        if not isinstance(data, dict) or 'status' not in data:
            raise CloudError('转存进度格式异常')
        status = data['status']
        detail = data.get('detail') or {}
        if status == 3 or (status == 2 and detail.get('code', 0) not in (0, '0', None)):
            raise TaskFailed('云盘转存任务失败，请检查空间、分享状态和同名文件')
        return status == 2
