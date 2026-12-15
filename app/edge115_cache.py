"""Bounded local 115 header and index storage."""
from contextlib import closing, contextmanager
import hashlib
import sqlite3
import time

MIB = 1 << 20


def cachekey(size, tag):
    return hashlib.sha256(("115/" + str(size) + "/" + tag).encode()).hexdigest()


class SegmentCache:
    def __init__(self, path, limit=2048 * MIB):
        self.path = path
        self.limit = limit
        self.init()

    @contextmanager
    def connect(self):
        with closing(sqlite3.connect(self.path, timeout=1)) as db, db:
            yield db

    def init(self):
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS parts(k TEXT PRIMARY KEY,h BLOB,t BLOB,cut INTEGER,used INTEGER,n INTEGER,digest BLOB)"
            )

    def save(self, key, first, last, cluster):
        n = len(first) + len(last)
        if n > self.limit:
            return False
        cut = len(first)
        if cluster and first[cluster : cluster + 4] == bytes.fromhex("1f43b675"):
            cut = min(cut, ((cluster + 65536 + MIB - 1) // MIB) * MIB)
        digest = hashlib.sha256(first + last).digest()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM parts WHERE k=?", (key,))
            total = db.execute("SELECT coalesce(sum(n),0) FROM parts").fetchone()[0]
            while total + n > self.limit:
                old, count = db.execute("SELECT k,n FROM parts ORDER BY used LIMIT 1").fetchone()
                db.execute("DELETE FROM parts WHERE k=?", (old,))
                total -= count
            db.execute(
                "INSERT INTO parts VALUES(?,?,?,?,?,?,?)", (key, first, last, cut, time.time_ns(), n, digest)
            )
        return True

    def load_cache(self, key):
        with self.connect() as db:
            row = db.execute("SELECT h,t,cut,digest FROM parts WHERE k=?", (key,)).fetchone()
            if not row:
                return
            a, b, c, digest = row
            if hashlib.sha256(a + b).digest() != digest:
                db.execute("DELETE FROM parts WHERE k=? AND digest=?", (key, digest))
                return
            db.execute("UPDATE parts SET used=? WHERE k=?", (time.time_ns(), key))
            if (
                c == MIB
                and a.startswith(bytes.fromhex("1a45dfa3"))
                and 0 <= a.find(bytes.fromhex("1f43b675"), 0, 192 * 1024)
            ):
                c = 256 * 1024
            return a, b, c
