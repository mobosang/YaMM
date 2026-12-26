"""Count request starts within an organizer task, excluding unrelated playback traffic."""
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar

_active = ContextVar('organizer_requests', default=None)
_details = ContextVar('organizer_file_details', default=None)
_work = ContextVar('guangya_detail_work', default=None)
_subject = ContextVar('guangya_detail_subject', default='other')


@contextmanager
def measuring(counters):
    token = _active.set(counters)
    try:
        yield
    finally:
        _active.reset(token)


def sent(kind):
    counts = _active.get()
    if counts is not None:
        counts[kind] += 1


@contextmanager
def measuring_details(counts):
    """Link native request starts to one planning/write turn, never to playback."""
    token = _details.set(counts)
    try:
        yield
    finally:
        _details.reset(token)


@asynccontextmanager
async def detail_work(name):
    """Carry a fixed operation label through nested calls, including owner/401 checks."""
    token = _work.set(name)
    try:
        yield
    finally:
        _work.reset(token)


@contextmanager
def detail_subject(default, directory):
    # Never put a filename, file ID, plan or account into the exported counters.
    token = _subject.set((_work.get() or default) + ('_dir' if directory else '_file'))
    try:
        yield
    finally:
        _subject.reset(token)


def detail_started(file_id):
    counts = _details.get()
    if counts is not None and file_id:
        counts[str(file_id)] += 1
    source = _subject.get()
    sent('detail_' + source)
    return source


def archive_reader():
    return 'probe' if _work.get() == 'probe' else 'strm'
