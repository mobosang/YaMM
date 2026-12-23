"""Bounded native page hints. Never use a cached row to authorize a deletion."""
import time
from collections import OrderedDict
from dataclasses import dataclass

from .cleanup import file_spec

LIST = '/file/get_file_list'
PAGE = 100
MAX_ENTRIES = 50000
MAX_DIRECTORIES = 4
TTL = 900


@dataclass
class Positions:
    created: float
    offsets: dict[str, int]


class NativePages:
    def __init__(self):
        self.index = OrderedDict()

    def confirmed(self, owner, parent, ids):
        # A receipt is a hint about shifted offsets, not proof of current contents.
        hint = self.index.get((owner, parent))
        if hint:
            removed = set(ids)
            hint.offsets = {fid: i for i, fid in enumerate(k for k in hint.offsets if k not in removed)}

    async def lookup(self, cloud, owner, parent, wanted):
        key = (owner, parent)
        hint = self.index.pop(key, None)
        if hint and time.monotonic() - hint.created < TTL and wanted and wanted <= hint.offsets.keys():
            pages = sorted({hint.offsets[fid] // PAGE for fid in wanted})
            if len(pages) < (len(hint.offsets) + PAGE - 1) // PAGE:
                files = await self._read(cloud, parent, pages, hint)
                if files is not None:
                    self.index[key] = hint
                    return files
        rows = await cloud.pages(LIST, {'parentId': parent})
        files = [file_spec(r) for r in rows]
        if PAGE < len(files) <= MAX_ENTRIES:
            offsets = {f['id']: i for i, f in enumerate(files)}
            if (len(offsets) == len(files) and '' not in offsets
                    and len({f['name'] for f in files}) == len(files)):
                self.index[key] = Positions(time.monotonic(), offsets)
                if len(self.index) > MAX_DIRECTORIES:
                    self.index.popitem(last=False)
        return files

    @staticmethod
    async def _read(cloud, parent, pages, hint):
        files = []
        total = len(hint.offsets)
        for page in pages:
            data = await cloud.call(LIST, {'parentId': parent, 'page': page, 'pageSize': PAGE})
            if not isinstance(data, dict) or str(data.get('total')) != str(total):
                return None
            rows = data.get('files', data.get('list'))
            start = page * PAGE
            if not isinstance(rows, list) or len(rows) != min(total - start, PAGE):
                return None
            if 'hasMore' in data and data['hasMore'] is not (start + len(rows) < total):
                return None
            for pos, row in enumerate(rows, start):
                item = file_spec(row)
                if hint.offsets.get(item['id']) != pos:
                    return None
                files.append(item)
        return files
