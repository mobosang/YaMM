import json
import sqlite3
import unittest
from types import SimpleNamespace

from app.archive_dedup import scan_duplicates


class ArchiveDedupTests(unittest.TestCase):
    def test_recheck_reads_current_index_and_distinguishes_empty_results(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.execute('CREATE TABLE strm_plans(id,settings)')
        db.execute('CREATE TABLE strm_items(plan_id,source,fingerprint,artifacts,om_hash,updated,state)')
        store = SimpleNamespace(db=db)
        digest = json.dumps([3, 'a' * 40])

        def add(name, state='done', key=digest):
            db.execute("INSERT INTO strm_items VALUES(1,?,?,'{}',?,0,?)",
                       ('/' + name, json.dumps([name, 1024, '']), key, state))

        add('removed.mkv', 'removed')
        add('unknown.mkv', key='')
        self.assertEqual(scan_duplicates(store)['summary']['indexed_files'], 0)
        add('a.mkv')
        self.assertEqual(scan_duplicates(store)['summary']['total_groups'], 0)
        add('b.mkv')
        result = scan_duplicates(store, q='not-found')
        self.assertEqual(result['summary']['indexed_files'], 2)
        self.assertEqual(result['summary']['total_groups'], 1)
        self.assertEqual(result['filtered_groups'], 0)
        self.assertEqual(len(scan_duplicates(store)['groups']), 1)
