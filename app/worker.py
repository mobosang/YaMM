import asyncio
import time
import json
import httpx
from .cloud import CloudError, TaskFailed
from .cleanup import legacy_manifest, file_spec, transferred_targets, targets_manifest, cleanup_snapshot_matches, resume_reduced_cleanup
from .directory_clear import DirectoryClear
from .store import BYTES_PER_GB


class Worker:
    def __init__(self, store, cloud, directory_clear=None, organizer=None):
        self.store, self.cloud = store, cloud
        self.organizer = organizer
        self.current_cleanup_id = None
        self.directory_clear = directory_clear or DirectoryClear(store, cloud)
        resume_reduced_cleanup(store)

    def discard_oversized(self, job_id, size):
        limit = self.store.get('share_size_limit_gb', 200)
        if size <= limit * BYTES_PER_GB:
            return False
        self.store.update_job(job_id, status='discarded',
                              error=f'分享总大小 {size:,} 字节（约 {size / BYTES_PER_GB:.3f} GB），'
                                    f'超过上限 {limit} GB；已丢弃，未提交转存')
        return True

    def defer_for_quota(self, job, quota, size=0):
        if quota['remaining_bytes'] >= max(1, size):
            return False
        if size > quota['limit_gb'] * BYTES_PER_GB:
            self.store.update_job(job['id'], status='failed',
                                  error=f'分享大小超过每日转存上限 {quota["limit_gb"]} GB，请调高上限后重试')
        else:
            self.store.update_job(job['id'], status='queued', quota_wait=1, attempts=job['attempts'],
                                  next_at=quota['resets_at'], error='今日剩余转存额度不足，等待额度恢复后继续')
        return True

    def transfer_owner_matches(self, job):
        owner = job.get('transfer_owner')
        if not owner or owner == self.store.get('cloud_cache_owner'):
            return True
        if job['remote_task']:
            self.store.update_job(job['id'], status='uncertain', error='光鸭账号已切换，请核对原账号的转存回执')
        else:
            self.store.update_job(job['id'], status='failed', error='光鸭账号已切换，不能用新账号提交原转存任务')
        return False

    async def process(self, job):
        jid = job['id']
        if not self.transfer_owner_matches(job):
            return
        if job['remote_task']:
            try:
                complete = await self.cloud.task(job['remote_task'])
                if not self.transfer_owner_matches(job):
                    return
                if complete:
                    now = time.time()
                    with self.store.db:
                        self.store.write_job(jid, status='success', error='', completed_at=now)
                        if self.organizer:
                            self.organizer.triggers.transfer(job, now)
                    if job['cleanup_enabled']:
                        try:
                            if job['cleanup_folder']:
                                manifest = await self.cloud.cleanup_manifest(job['target_id'], job['cleanup_folder'], job['cleanup_name'])
                            else:
                                plan = json.loads(job['cleanup_plan'])
                                rows = await self.cloud.pages('/file/get_file_list', {'parentId': job['target_id']})
                                targets = transferred_targets(plan, rows)
                                manifest = await targets_manifest(self.cloud, job['target_id'], targets)
                                self.store.claim_cleanup(jid, [x['id'] for x in targets])
                                self.store.update_job(jid, cleanup_targets=json.dumps(targets, ensure_ascii=False))
                            self.store.update_job(jid, cleanup_manifest=manifest, cleanup_state='pending')
                        except Exception:
                            self.store.update_job(jid, cleanup_state='blocked', cleanup_error='转存已完成，但无法唯一定位新增资源或记录快照；不会自动删除')
                else:
                    self.store.update_job(jid, next_at=time.time() + 30)
            except (CloudError, httpx.HTTPError) as error:
                if isinstance(error, TaskFailed):
                    self.store.update_job(jid, status='failed', error=str(error))
                else:
                    self.store.update_job(jid, next_at=time.time() + 60, error='查询进度暂不可用；保留原云端任务，稍后继续查询')
            return
        if self.organizer and self.organizer.holds_transfer(job['target_name'], jid, job['target_id']):
            return
        if self.defer_for_quota(job, self.store.transfer_quota()):
            return
        attempts = job['attempts'] + 1
        self.store.update_job(jid, status='preparing', attempts=attempts, quota_wait=0)
        stage = '核对分享大小'
        parent = job['target_id']
        try:
            size = await self.cloud.share_size(job['share_id'])
            if self.discard_oversized(jid, size) or self.defer_for_quota(job, self.store.transfer_quota(), size):
                return
            stage = '读取分享'
            if job['cleanup_enabled'] or self.organizer:
                access, ids, title, *details = await self.cloud.prepare(job['share_id'], job['code'], details=True)
                source_rows = details[0] if details else []
            else:
                access, ids, title = await self.cloud.prepare(job['share_id'], job['code'])
            if not job['resource_name'] and title:
                self.store.update_job(jid, resource_name=title)
            if job['cleanup_enabled']:
                stage = '核对保存目录'
                # Old empty temporary folders are not reused or deleted here.
                if job['cleanup_folder']:
                    manifest = await self.cloud.cleanup_manifest(parent, job['cleanup_folder'], job['cleanup_name'])
                    if manifest != '[]':
                        raise CloudError('旧临时目录已有内容，请核对后移走内容再重试')
                before = await self.cloud.pages('/file/get_file_list', {'parentId': parent})
                plan = {'before': [file_spec(x) for x in before], 'source': [file_spec(x) for x in source_rows]}
                self.store.update_job(jid, cleanup_plan=json.dumps(plan, ensure_ascii=False),
                                      cleanup_folder='', cleanup_name='', cleanup_targets='')
        except (CloudError, httpx.HTTPError) as error:
            if (isinstance(error, CloudError) and error.login and self.store.get('cloud_login_expired')
                    and job.get('transfer_owner') and job['transfer_owner'] == self.store.get('cloud_cache_owner')
                    and job.get('transfer_bytes') is None and not job.get('completed_at')
                    and not job.get('cleanup_folder') and not job.get('cleanup_task')):
                # No submission or quota reservation yet. Keep the original owner and retry budget.
                self.store.update_job(jid, status='queued', attempts=job['attempts'],
                                      error='等待光鸭原账号重新授权，尚未提交转存')
                return
            retryable = isinstance(error, httpx.HTTPError) or error.retryable
            retry = retryable and attempts < 3
            reason = str(error) if isinstance(error, CloudError) else '网络连接失败或超时'
            self.store.update_job(jid, status='queued' if retry else 'failed',
                                  next_at=time.time() + max(60, 15 * 2 ** attempts),
                                  error=f'{stage}失败：{reason}；未提交转存' +
                                        (f'，稍后重试（已尝试 {attempts}/3 次）' if retry else '，请核对后重试'))
            return
        except Exception:
            self.store.update_job(jid, status='failed', error=f'{stage}发生异常，未提交转存；请检查接口或配置后重试')
            return
        # Settings may change while share and destination metadata are being read.
        if not self.transfer_owner_matches(job):
            return
        if self.organizer and self.organizer.holds_transfer(job['target_name'], jid, job['target_id']):
            self.store.update_job(jid, status='queued', attempts=job['attempts'], quota_wait=job['quota_wait'])
            return
        if self.discard_oversized(jid, size):
            return
        quota = self.store.reserve_transfer(jid, size)
        if quota is not None:
            self.defer_for_quota(job, quota, size)
            return
        try:
            task = await self.cloud.submit(access, ids, parent)
        except (CloudError, httpx.HTTPError):
            # A timeout/5xx can happen AFTER the cloud accepted the request.
            self.store.update_job(jid, status='uncertain', error='提交未取得明确回执，可能已转存。请核对云盘后手动重试，避免重复文件')
            return
        with self.store.db:
            self.store.write_job(jid, status='submitted', remote_task=task, next_at=time.time() + 15)
            if self.organizer:
                names = [file_spec(row)['name'] for row in source_rows]
                self.store.db.execute('INSERT OR REPLACE INTO organizer_transfer_hints VALUES (?,?)',
                                      (jid, json.dumps(names, ensure_ascii=False)))

    async def cleanup(self, job):
        jid = job['id']
        if job['cleanup_state'] == 'submitted':
            try:
                if await self.cloud.task(job['cleanup_task']):
                    self.store.update_job(jid, cleanup_state='done', cleanup_error='', cleanup_completed_at=time.time())
                else:
                    self.store.update_job(jid, cleanup_next=time.time() + 60)
            except TaskFailed:
                self.store.update_job(jid, cleanup_state='blocked', cleanup_error='云盘删除任务失败，请手动核对；不会重新提交')
            except Exception:
                self.store.update_job(jid, cleanup_next=time.time() + 60, cleanup_error='删除进度暂不可查，只查询原任务，不会重新提交')
            return
        if (not self.store.get('auto_cleanup', False) or job['status'] != 'success'
            or job['cleanup_state'] != 'pending' or not job['cleanup_enabled']
            or time.time() - (job['completed_at'] if job['completed_at'] is not None else job['created'])
                < self.store.get('cleanup_minutes', 60) * 60):
            return
        try:
            if job['cleanup_targets']:
                manifest = await targets_manifest(self.cloud, job['target_id'], json.loads(job['cleanup_targets']))
            elif job['completed_at'] is None:
                manifest = await legacy_manifest(self.cloud, job['target_id'], job['cleanup_folder'], job['cleanup_name'])
            else:
                manifest = await self.cloud.cleanup_manifest(job['target_id'], job['cleanup_folder'], job['cleanup_name'])
            if not job['cleanup_manifest']:
                raise CloudError('缺少转存时的内容快照，不能确认删除范围')
            if not cleanup_snapshot_matches(job['cleanup_manifest'], manifest, bool(job['cleanup_targets'])):
                raise CloudError('当前文件清单与原快照不同：存在新增、修改、移动或快照异常；仅减少文件才允许清理')
            if self.organizer and self.organizer.protects_cleanup(job, manifest):
                self.store.update_job(jid, cleanup_next=time.time() + 300,
                                      cleanup_error='目标仍有待整理视频，5 分钟后重新核对')
                return
        except (httpx.TransportError, TimeoutError):
            self.store.update_job(jid, cleanup_next=time.time() + 300,
                                  cleanup_error='读取云盘超时或网络暂不可用，未提交删除；5 分钟后重新核对')
            return
        except CloudError as error:
            if error.retryable:
                self.store.update_job(jid, cleanup_next=time.time() + 300,
                                      cleanup_error='云盘限流或服务暂不可用，未提交删除；5 分钟后重新核对')
            else:
                self.store.update_job(jid, cleanup_state='blocked', cleanup_error='清理核对失败：' + str(error))
            return
        except ValueError:
            self.store.update_job(jid, cleanup_state='blocked', cleanup_error='原目标已移动、改名、不存在或记录无法解析；未提交删除，不会按同名文件替代')
            return
        except Exception:
            self.store.update_job(jid, cleanup_state='blocked', cleanup_error='清理核对发生内部异常，未提交删除；请更新版本后重新核对')
            return
        # A user can turn cleanup off while the read-only check is awaiting the network.
        if (not self.store.get('auto_cleanup', False)
            or time.time() - (job['completed_at'] if job['completed_at'] is not None else job['created'])
                < self.store.get('cleanup_minutes', 60) * 60):
            return
        self.store.update_job(jid, cleanup_state='deleting', cleanup_error='')
        try:
            if job['cleanup_targets']:
                task = await self.cloud.delete_cleanup_targets([x['id'] for x in json.loads(job['cleanup_targets'])])
            else:
                task = await self.cloud.delete_cleanup_folder(job['cleanup_folder'])
        except Exception:
            self.store.update_job(jid, cleanup_state='uncertain', cleanup_error='删除结果不明，请手动核对；不会再次删除')
            return
        self.store.update_job(jid, cleanup_state='submitted', cleanup_task=task, cleanup_next=time.time() + 30)

    async def cleanup_due(self):
        # Wall-clock timestamps are persisted; no in-memory one-hour timers.
        jobs = self.store.rows("""SELECT * FROM jobs WHERE status='success' AND cleanup_enabled=1
            AND cleanup_next<=? AND (cleanup_state='submitted' OR
            (cleanup_state='pending' AND ((completed_at IS NOT NULL AND completed_at<=?)
            OR (completed_at IS NULL AND created<=?)) AND ?=1)) ORDER BY COALESCE(completed_at,created),id LIMIT 1""",
            (time.time(), time.time() - self.store.get('cleanup_minutes', 60)*60,
             time.time() - self.store.get('cleanup_minutes', 60)*60, bool(self.store.get('auto_cleanup', False))))
        if jobs:
            self.current_cleanup_id = jobs[0]['id']
            try:
                await self.cleanup(jobs[0])
            finally:
                self.current_cleanup_id = None

    async def run(self):
        last_cleanup_check = None
        preferred_status = 'queued'
        while True:
            if self.store.get('cloud_token') and not self.store.get('cloud_login_expired'):
                async with self.cloud.operation_lock:
                    if not await self.directory_clear.step():
                        jobs = self.next_jobs(preferred_status)
                        if jobs:
                            preferred_status = 'submitted' if jobs[0]['status'] == 'queued' else 'queued'
                            try:
                                await self.process(jobs[0])
                            except Exception:
                                self.store.update_job(jobs[0]['id'], status='uncertain', error='处理异常，请检查任务与云盘状态')
                        if (last_cleanup_check is None or time.monotonic() - last_cleanup_check
                                >= self.store.get('cleanup_interval_seconds', 30)):
                            await self.cleanup_due()
                            last_cleanup_check = time.monotonic()
                if self.organizer:
                    await self.directory_clear.step_organizer_empty(self.organizer)
            await asyncio.sleep(1)

    def next_jobs(self, preferred_status):
        holds = self.organizer.cloud_sources(holding=True) if self.organizer else []
        permitted = self.organizer.permitted_transfer() if self.organizer else None
        return self.store.rows("""SELECT * FROM jobs WHERE status IN ('queued','submitted') AND next_at<=?
            AND (status='submitted' OR id=? OR (remote_task IS NOT NULL AND remote_task!='') OR NOT EXISTS (
                SELECT 1 FROM json_each(?) AS held WHERE rtrim(target_name,'/')=held.value
                OR instr(target_name,held.value || '/')=1 OR instr(held.value,rtrim(target_name,'/') || '/')=1))
            ORDER BY CASE WHEN status=? THEN 0 ELSE 1 END,id=? DESC,next_at,id LIMIT 1""",
                               (time.time(), permitted, json.dumps(holds), preferred_status, permitted))
