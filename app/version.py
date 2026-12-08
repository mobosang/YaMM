import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import VERSION


BUILD_REF_FILE = Path(__file__).with_name('build_ref.txt')


def display_version():
    version = os.environ.get('APP_VERSION') or VERSION
    ref = os.environ.get('YAMM_BUILD_REF', '').strip()
    if not ref:
        try:
            ref = BUILD_REF_FILE.read_text(encoding='utf-8').strip()
        except OSError:
            return version
    commit, _, committed_at = ref.partition(' ')
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        return version
    try:
        timestamp = datetime.fromisoformat(committed_at)
    except ValueError:
        return version
    if timestamp.tzinfo is None:
        return version
    date = timestamp.astimezone(timezone(timedelta(hours=8))).date()
    return f'{date.isoformat()}-{version}-{commit[:7]}'
