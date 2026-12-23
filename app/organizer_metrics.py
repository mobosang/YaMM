"""Count request starts within an organizer task, excluding unrelated playback traffic."""
from contextlib import contextmanager
from contextvars import ContextVar

_active = ContextVar('organizer_requests', default=None)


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
