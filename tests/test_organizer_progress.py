"""The work counter, file inventory and transfer journal have distinct lifetimes."""
import json
import unittest
from dataclasses import replace

from app.cd2 import Entry
from app.organizer import IdentifiedCandidate, ScanRun
from app.organizer_discovery import ScanCursor, conflict_key
from app.organizer_local.transfers import PendingRecognition, TransferSlice, resume_slice, save_slice
from app.organizer_rules import Clues


VIDEO = Entry('/source/show/01.mkv', '42', size=800, modified='100', account='owner',
              optical_hash=(3, 'a' * 40))


class VideoProgressTests(unittest.TestCase):
    def test_one_status_per_video_across_passes_and_restart(self):
        run = ScanRun(9, 1, scanned=400)
        rows = {}
        for i, state in enumerate(('done', 'retired', 'review', 'uncertain', 'planned', 'waiting', 'moving'), 1):
            row = dict(id=i, file_id=str(i), source=f'/source/{i}.mkv', state=state)
            rows[i] = row
            run.results[i] = state
            run.files.track(row)
            run.files.observe(replace(VIDEO, id=str(i), path=f'/source/renamed-{i}.mkv'))
        run.files.observe(VIDEO)
        run.files.skip(VIDEO)
        run.files.skip(VIDEO)
        run.files.frozen.add(99)
        run.results[99] = 'uncertain'
        run.files.track(dict(id=99, file_id='99', source='/frozen.mkv', state='uncertain'))
        progress = run.status({})['file_progress']
        self.assertEqual(progress, dict(total=8, done=1, retired=1, skipped=1, review=2, receipts=1,
                                        pending=3, frozen=1, partial=False))
        self.assertEqual(run.status({})['counts']['review'], 2)
        self.assertNotIn('source', json.dumps(progress))
        restored = ScanRun(9, 1)
        self.assertFalse(restored.restore(run.checkpoint()))
        self.assertEqual(restored.status({})['file_progress'], progress)
        restored.files.track(dict(rows[3], id=100, state='done'))
        restored.results[100] = 'done'
        restored.results[4] = 'done'
        progress = restored.status({})['file_progress']
        self.assertEqual((progress['total'], progress['done'], progress['review'], progress['receipts']),
                         (8, 3, 0, 0))

    def test_legacy_checkpoint_does_not_turn_scans_into_files(self):
        run = ScanRun(9, 1, scanned=21723, pending_entries={VIDEO.path: VIDEO})
        payload = json.loads(run.checkpoint())
        del payload['files'], payload['transfer_resume']
        restored = ScanRun(9, 1)
        self.assertTrue(restored.restore(json.dumps(payload)))
        self.assertTrue(restored.files.partial)
        self.assertEqual(restored.status({})['file_progress']['total'], 1)
        self.assertFalse(restored.restore(restored.checkpoint()))
        self.assertTrue(restored.files.partial)

    def test_path_fallback_and_same_name_replacement_remain_distinct(self):
        run = ScanRun(9, 1)
        for entry in (VIDEO, replace(VIDEO, id='43'), replace(VIDEO, id=''), replace(VIDEO, id='')):
            run.files.observe(entry)
        run.files.track(dict(id=100, file_id=VIDEO.id, source=VIDEO.path, state='waiting'))
        run.files.missing(VIDEO, 100)
        progress = run.status({})['file_progress']
        self.assertEqual((progress['total'], progress['skipped'], progress['pending']), (3, 1, 2))


class TransferContinuationTests(unittest.TestCase):
    def test_overlapping_paths_require_an_exact_revision_and_owner(self):
        for change in (dict(id='other'), dict(size=900), dict(modified='101'), dict(account='other'),
                       dict(path='/source/02.mkv'), dict(optical_hash=(3, 'b' * 40))):
            self.assertFalse(TransferSlice({VIDEO.path: VIDEO}).covered(replace(VIDEO, **change)))
        for change in (dict(id=''), dict(modified=''), dict(optical_hash=None), dict(read_only=True),
                       dict(account='')):
            item = replace(VIDEO, **change)
            self.assertFalse(TransferSlice({item.path: item}).covered(item))
        self.assertTrue(TransferSlice({VIDEO.path: VIDEO}).covered(VIDEO))
        cursor = ScanCursor([], set(), [VIDEO])
        self.assertTrue(TransferSlice(cursor=cursor).covered(VIDEO))
        cursor.ambiguous = frozenset({conflict_key(VIDEO)})
        self.assertFalse(TransferSlice(cursor=cursor).covered(VIDEO))
        cursor.ambiguous, cursor.offset = frozenset(), 1
        self.assertFalse(TransferSlice(cursor=cursor).covered(VIDEO))

    def test_interrupted_slice_resumes_only_exact_revisions_and_keeps_original_snapshot(self):
        batch = [dict(path='/source/a', revision='r1'), dict(path='/source/b', revision='r2')]
        cursor = ScanCursor(['/source/b'], {'1'}, [VIDEO, replace(VIDEO, id='43')], offset=1,
                            pending_directory_ids={'/source/b': '2'})
        child = ScanRun(9, 1, batch=batch, cursor=cursor, pending_entries={VIDEO.path: VIDEO})
        parent = ScanRun(9, 1, transfer_resume=save_slice(child))
        parent.restore(parent.checkpoint())
        saved = parent.transfer_resume
        changed = ScanRun(9, 1, batch=[batch[0], dict(batch[1], revision='r3')], transfer_slice=TransferSlice())
        self.assertFalse(resume_slice(changed, saved))
        self.assertIsNone(changed.cursor)
        resumed = ScanRun(9, 1, batch=batch[::-1], transfer_slice=TransferSlice())
        self.assertTrue(resume_slice(resumed, saved))
        self.assertEqual([e.id for e in resumed.cursor.entries], ['43'])
        self.assertEqual(resumed.pending_entries, {VIDEO.path: VIDEO})
        resumed.cursor.pending.clear()
        resumed.cursor.pending_directory_ids.clear()
        self.assertEqual(saved['walk']['pending'], ['/source/b'])
        self.assertEqual(saved['walk']['pending_directory_ids'], {'/source/b': '2'})
        covered = ScanRun(9, 1, batch=batch, transfer_slice=TransferSlice({VIDEO.path: VIDEO}))
        self.assertTrue(resume_slice(covered, saved))
        self.assertFalse(covered.pending_entries)
        self.assertEqual(covered.index_counts['transfer_shared'], 1)
        child.missing_hints.add('/source/a')
        self.assertIsNone(save_slice(child))
        child.missing_hints.clear()
        child.deferred_entries[VIDEO.path] = VIDEO
        self.assertIsNone(save_slice(child))

    def test_hint_is_one_shot_and_does_not_authorize_writes_or_survive_changes(self):
        hint = PendingRecognition()
        row = dict(id=8, updated=3, review_action='', plan='')
        result = IdentifiedCandidate(Clues('Show', 2023, 'tv', 1, 1, (1,)), {}, 'folder', '01.mkv', 'TV', {})
        hint.bind('rules', 'digest', {})
        hint.remember(VIDEO, row, result)
        self.assertIs(hint.take(VIDEO, row), result)
        self.assertIsNone(hint.take(VIDEO, row))
        for change in (dict(updated=4), dict(id=9), dict(plan='{}'), dict(review_action='reprocess'),
                       dict(depends_on_id=67)):
            hint.remember(VIDEO, row, result)
            self.assertIsNone(hint.take(VIDEO, dict(row, **change)))
        for change in (dict(local_winner={'id': 3}), dict(refresh_identity=True), dict(duplicate_paths=('a',)),
                       dict(clues=replace(result.clues, uncertain=True))):
            hint.remember(VIDEO, row, replace(result, **change))
            self.assertIsNone(hint.take(VIDEO, row))
        hint.remember(VIDEO, row, result)
        self.assertIsNone(hint.take(replace(VIDEO, optical_hash=(3, 'b' * 40)), row))
        hint.remember(VIDEO, row, result)
        hint.bind('rules', 'changed', {VIDEO.path: VIDEO})
        self.assertIsNone(hint.take(VIDEO, row))
