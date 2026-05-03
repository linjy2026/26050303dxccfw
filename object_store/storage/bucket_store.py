import os
import time
import sqlite3
import json
import threading
from contextlib import contextmanager
from typing import Optional, List, Dict, Any
from dataclasses import dataclass, asdict

from object_store.config import Config
from object_store.utils.helpers import is_valid_bucket_name


@dataclass
class BucketInfo:
    name: str
    created_at: float
    metadata: Dict[str, str]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'BucketInfo':
        return cls(
            name=data['name'],
            created_at=data['created_at'],
            metadata=data.get('metadata', {})
        )


class BucketStore:
    def __init__(self, config: Config):
        self._config = config
        self._buckets_path = config.buckets_path
        self._db_path = config.metadata_db_path
        self._local = threading.local()
        os.makedirs(self._buckets_path, exist_ok=True)
        self._init_db()

    def _init_db(self):
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS buckets (
                    name TEXT PRIMARY KEY NOT NULL,
                    created_at REAL NOT NULL,
                    metadata TEXT
                )
            ''')
            conn.commit()

    @contextmanager
    def _get_connection(self):
        if not hasattr(self._local, 'conn'):
            self._local.conn = sqlite3.connect(
                self._db_path,
                check_same_thread=False,
                isolation_level=None
            )
            self._local.conn.execute("PRAGMA journal_mode=WAL")
            self._local.conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn.row_factory = sqlite3.Row
        yield self._local.conn

    def _get_bucket_dir(self, bucket_name: str) -> str:
        return os.path.join(self._buckets_path, bucket_name)

    def create_bucket(self, bucket_name: str, metadata: Optional[Dict[str, str]] = None) -> Optional[BucketInfo]:
        if not is_valid_bucket_name(bucket_name):
            return None
        bucket_dir = self._get_bucket_dir(bucket_name)
        now = time.time()
        with self._get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute('''
                    INSERT INTO buckets (name, created_at, metadata)
                    VALUES (?, ?, ?)
                ''', (
                    bucket_name,
                    now,
                    json.dumps(metadata or {})
                ))
                conn.commit()
                os.makedirs(bucket_dir, exist_ok=True)
                return BucketInfo(
                    name=bucket_name,
                    created_at=now,
                    metadata=metadata or {}
                )
            except sqlite3.IntegrityError:
                return None

    def get_bucket(self, bucket_name: str) -> Optional[BucketInfo]:
        if not is_valid_bucket_name(bucket_name):
            return None
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM buckets WHERE name = ?
            ''', (bucket_name,))
            row = cursor.fetchone()
            if row is None:
                return None
            data = dict(row)
            data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
            return BucketInfo.from_dict(data)

    def bucket_exists(self, bucket_name: str) -> bool:
        return self.get_bucket(bucket_name) is not None

    def delete_bucket(self, bucket_name: str) -> bool:
        if not is_valid_bucket_name(bucket_name):
            return False
        bucket_dir = self._get_bucket_dir(bucket_name)
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                DELETE FROM buckets WHERE name = ?
            ''', (bucket_name,))
            if cursor.rowcount == 0:
                return False
            conn.commit()
            try:
                if os.path.exists(bucket_dir) and os.path.isdir(bucket_dir):
                    os.rmdir(bucket_dir)
            except OSError:
                pass
            return True

    def list_buckets(self) -> List[BucketInfo]:
        buckets = []
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM buckets ORDER BY created_at
            ''')
            for row in cursor.fetchall():
                data = dict(row)
                data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
                buckets.append(BucketInfo.from_dict(data))
        return buckets

    def close(self) -> None:
        if hasattr(self._local, 'conn'):
            try:
                self._local.conn.close()
            except Exception:
                pass
