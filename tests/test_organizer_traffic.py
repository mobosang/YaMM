import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from app import cd2_pb2 as wire
from app.organizer_traffic import OrganizerTraffic, download_rates, traffic_periods
from app.store import Store, TRANSFER_DAY_TIMEZONE


def local(year, month, day, hour=0, minute=0, second=0):
    return datetime(year, month, day, hour, minute, second, tzinfo=TRANSFER_DAY_TIMEZONE).timestamp()


class TrafficTests(unittest.TestCase):
    def test_month_end_and_daily_cutover(self):
        rules = {'reset_day': 31, 'reset_time': '04:15'}
        before = traffic_periods(local(2027, 2, 28, 4, 14), rules)
        after = traffic_periods(local(2027, 2, 28, 4, 15), rules)
        self.assertEqual(before['day'], (local(2027, 2, 27, 4, 15), local(2027, 2, 28, 4, 15)))
        self.assertEqual(before['month'], (local(2027, 1, 31, 4, 15), local(2027, 2, 28, 4, 15)))
        self.assertEqual(after['month'], (local(2027, 2, 28, 4, 15), local(2027, 3, 31, 4, 15)))

    def test_count_only_configured_cloud_and_unambiguous_probes(self):
        items = [wire.DownloadFileInfo(filePath='/光鸭云盘/media.mkv', bytesPerSecond=200, process=['12(/app/bin/ffprobe)']),
                 wire.DownloadFileInfo(filePath='/光鸭云盘/mixed.mkv', bytesPerSecond=30, process=['ffprobe', 'ffmpeg']),
                 wire.DownloadFileInfo(filePath='/光鸭云盘2/unrelated.mkv', bytesPerSecond=100, process=['ffprobe']),
                 wire.DownloadFileInfo(filePath='/光鸭云盘/unknown.mkv', bytesPerSecond=float('nan'))]
        self.assertEqual(download_rates(items, '/光鸭云盘'), (230, 200))

    def test_sampling_splits_reset_boundary_and_omits_outage_gaps(self):
        class Organizer:
            def config(self, profile_id):
                return {'cd2_url': 'http://localhost:19798', 'cd2_token': 'test-private'}

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Store(Path(tmp.name))
        self.addCleanup(store.db.close)
        monitor = OrganizerTraffic(store, Organizer())
        monitor.save({'enabled': True, 'reset_time': '04:15', 'reset_day': 3})
        source = monitor.key('http://localhost:19798', '/光鸭云盘')
        cutover = local(2026, 12, 3, 4, 15)
        monitor.record(source, cutover - 2, (100, 20))
        monitor.record(source, cutover + 2, (300, 60))
        monitor.record(source, cutover + 40, (900, 900))
        with patch('app.organizer_traffic.time.time', return_value=cutover + 41):
            result = monitor.status()
        self.assertNotIn('test-private', str(result))
        for period in result['periods'].values():
            self.assertEqual(period['bytes'], 400)
            self.assertEqual(period['probe_bytes'], 80)
            self.assertEqual(period['seconds'], 2)

    def test_onemedia_uses_shared_resets_without_counting_run_totals_twice(self):
        class Organizer:
            def config(self, profile_id):
                return {'cd2_url': 'http://localhost:19798', 'cd2_token': 'test-private'}

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Store(tmp.name)
        self.addCleanup(store.db.close)
        monitor = OrganizerTraffic(store, Organizer())
        monitor.save({'enabled': True, 'reset_time': '04:15', 'reset_day': 2, 'cloud_path': '/光鸭云盘/test'})
        address = 'http://localhost:19798'
        cutover = local(2026, 12, 3, 4, 15)
        store.execute('INSERT INTO organizer_profiles(id,name,settings) VALUES (?,?,?)',
                      (1, '光鸭', json.dumps({'cd2_url': address})))
        store.execute('INSERT INTO organizer_profiles(id,name,settings) VALUES (?,?,?)',
                      (2, '其他 CD2', json.dumps({'cd2_url': 'http://other:19798'})))
        for plan, profile, path in ((1, 1, '/光鸭云盘/test/电影'), (2, 1, '/光鸭云盘/testing'), (3, 2, '/光鸭云盘/test')):
            store.execute('INSERT INTO strm_plans(id,settings) VALUES (?,?)',
                          (plan, json.dumps({'profile_id': profile, 'source': path})))
        for run, plan, finish, measured, unknown in (
            (1, 1, cutover - 20, 17, 1),
            (2, 1, cutover + 1, 31, 0),
            (3, 1, cutover + 10, 300, 1),
            (4, 2, cutover + 1, 999, 0),
            (5, 3, cutover + 1, 888, 0),
            (6, 1, local(2026, 12, 2, 4, 14), 99, 0),
        ):
            store.execute('''INSERT INTO strm_runs(id,plan_id,trigger,state,started,finished,probe_bytes,probe_unknown)
                VALUES (?,?,'poll','done',?,?,?,?)''', (run, plan, finish - 20, finish, measured, unknown))
        for server, folder, finish, measured, kind in (
            (address, '/光鸭云盘/test/电影', cutover - 1, 100, ''),
            (address, '/光鸭云盘/test/自定义分类', cutover, 200, 'movie'),
            (address, '/光鸭云盘/test/自定义分类', cutover + 1, 5, 'movie'),
            (address, '/光鸭云盘/test/电影', cutover + 2, 7, 'tv'),
            (address, '/光鸭云盘/test/电影', cutover + 3, None, 'movie'),
            (address, '/光鸭云盘/test/电影', cutover + 4, 0, 'movie'),
            (address, '/光鸭云盘/testing/电影', cutover + 2, 999, 'movie'),
            ('http://other:19798', '/光鸭云盘/test/电影', cutover + 2, 888, 'movie'),
        ):
            store.execute('''INSERT INTO strm_onemedia_reads(run_id,cd2_address,source,started,finished,bytes,media_kind)
                VALUES (3,?,?,?,?,?,?)''', (server, folder + '/样例.mkv', finish - 1, finish, measured, kind))
        with patch('app.organizer_traffic.time.time', return_value=cutover + 16):
            periods = monitor.status()['periods']
        self.assertEqual((periods['day']['onemedia_bytes'], periods['day']['onemedia_unknown']), (243, 1))
        self.assertEqual((periods['month']['onemedia_bytes'], periods['month']['onemedia_unknown']), (360, 2))
        self.assertEqual(periods['day']['onemedia_movie_reads'], 2)
        self.assertEqual(periods['day']['onemedia_tv_reads'], 1)
        self.assertEqual(periods['day']['onemedia_reads'], 3)
        self.assertEqual(periods['month']['onemedia_movie_reads'], 3)
        self.assertEqual(periods['month']['onemedia_tv_reads'], 1)
        self.assertEqual(periods['month']['onemedia_reads'], 4)
        self.assertIsNone(periods['day']['bytes'])

    def test_incomplete_media_read_retains_unknown_usage_after_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            when = local(2026, 12, 3, 4, 15)
            store.execute('''INSERT INTO strm_onemedia_reads(run_id,cd2_address,source,started)
                VALUES (1,'http://cd2:19798','/光鸭云盘/test.mkv',?)''', (when,))
            store.db.close()
            store = Store(directory)
            try:
                monitor = OrganizerTraffic(store, None)
                self.assertEqual(monitor.onemedia_usage('http://cd2:19798', '/光鸭云盘', when, when + 60),
                                 {'onemedia_bytes': 0, 'onemedia_unknown': 1, 'onemedia_movie_reads': 0,
                                  'onemedia_tv_reads': 0, 'onemedia_reads': 0})
            finally:
                store.db.close()

    def test_resource_audit_separates_plans_with_identical_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            try:
                path = '/cloud/archive/movie.mkv'
                for pid in (1, 2):
                    store.execute('INSERT INTO strm_plans(id,settings) VALUES (?,?)',
                                  (pid, json.dumps({'profile_id': pid})))
                    store.execute("""INSERT INTO strm_runs(id,plan_id,trigger,state,started)
                                  VALUES (?,?,'manual','done',1)""", (pid, pid))
                    store.execute("""INSERT INTO strm_items(plan_id,source,state,updated)
                                  VALUES (?,?,'done',10)""", (pid, path))
                    store.execute("""INSERT INTO strm_onemedia_reads(run_id,cd2_address,source,started,finished,bytes)
                                  VALUES (?,?,?,1,2,?)""", (pid, f'http://cd2-{pid}', path, pid * 100))
                    store.execute("""INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,
                                  state,destination,created,updated)
                                  VALUES (?,'/in/movie.mkv',?,'id',100,'1','done',?,1,?)""",
                                  (str(pid), pid, path, pid + 5))
                monitor = OrganizerTraffic(store, None)
                for page in (1, 2):
                    audit = monitor.resource_audit(page=page, page_size=1)
                    self.assertEqual(audit['nova_event_scope'], 'path')
                    row = audit['items'][0]
                    self.assertEqual(row['plan_id'], page)
                    self.assertEqual(row['onemedia_bytes'], page * 100)
                    self.assertEqual(row['organized_at'], page + 5)
                    self.assertEqual(row['onemedia_reads'], 1)
            finally:
                store.db.close()

    def test_resource_audit_combines_organize_onemedia_and_nova_link_events(self):
        from app.cd2_link_cache import CD2LinkCache
        with tempfile.TemporaryDirectory() as directory:
            store = Store(directory)
            try:
                cache = CD2LinkCache(directory + '/links.sqlite3')
                now = local(2026, 12, 5, 10, 0)
                store.execute('INSERT INTO strm_plans(id,settings) VALUES (1,?)', (json.dumps({'profile_id': 1}),))
                store.execute("""INSERT INTO strm_runs(id,plan_id,trigger,state,started)
                              VALUES (1,1,'manual','done',1)""")
                src_zero = '/光鸭云盘/Media/电影/零流量 (2025)/movie.mkv'
                src_fetched = '/光鸭云盘/Media/剧集/样本 (2025)/S01E01.mkv'
                store.execute('''INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,created,updated)
                    VALUES ('s','/in/a.mkv',1,'f1',100,'1','done',?,?,?)''', (src_zero, now - 120, now - 100))
                store.execute('''INSERT INTO strm_items(plan_id,source,state,probe_status,probe_bytes,om_status,notice_status,updated)
                    VALUES (1,?,'done','ready',0,'hit','Emby 已接收通知',?)''', (src_zero, now - 60))
                store.execute('''INSERT INTO strm_items(plan_id,source,state,probe_status,probe_bytes,om_status,notice_status,updated)
                    VALUES (1,?,'done','ready',65536,'stored','NovaEmby 已触发刷新',?)''', (src_fetched, now - 30))
                store.execute('''INSERT INTO strm_onemedia_reads(run_id,cd2_address,source,started,finished,bytes)
                    VALUES (1,'http://cd2:19798',?,?,?,65536)''', (src_fetched, now - 35, now - 31))
                cache.record_event(src_fetched, now - 10, cached=False, user_agent='NovaEmby/1.0')
                cache.record_event(src_fetched, now - 5, cached=True, user_agent='SenPlayer/2.0')

                monitor = OrganizerTraffic(store, None)
                audit = monitor.resource_audit(cache, page=1)
                self.assertTrue(audit['link_cache_available'])
                self.assertEqual(audit['total'], 2)
                by_source = {row['source']: row for row in audit['items']}

                zero = by_source[src_zero]
                self.assertEqual(zero['organize_bytes'], 0)
                self.assertEqual(zero['onemedia_bytes'], 0)
                self.assertEqual(zero['nova_verdict'], 'zero')
                self.assertEqual(zero['total_direct_bytes'], 0)

                fetched = by_source[src_fetched]
                self.assertEqual(fetched['onemedia_bytes'], 65536)
                self.assertEqual(fetched['nova_verdict'], 'fetched')
                self.assertEqual(fetched['nova_total_count'], 2)
                self.assertEqual(fetched['nova_after_count'], 2)
                self.assertEqual(fetched['nova_direct_count'], 1)
                self.assertEqual(fetched['nova_cached_count'], 1)
                self.assertEqual(fetched['nova_last_ua'], 'SenPlayer/2.0')

                filtered = monitor.resource_audit(cache, page=1, query='零流量')
                self.assertEqual(filtered['total'], 1)
                self.assertEqual(filtered['items'][0]['source'], src_zero)
            finally:
                store.db.close()
