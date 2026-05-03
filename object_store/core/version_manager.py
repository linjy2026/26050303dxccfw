import sqlite3
import json
import time
from dataclasses import dataclass
from typing import Optional, List, Dict, Any
from contextlib import contextmanager
from enum import Enum

from object_store.config import Config
from object_store.storage import ObjectMetadata


class VersionStatus(Enum):
    CURRENT = "current"
    ARCHIVED = "archived"
    DELETED = "deleted"


@dataclass
class ObjectVersion:
    version_id: str
    bucket: str
    key: str
    size: int
    md5: str
    etag: str
    block_index: List[Dict[str, Any]]
    created_at: float
    is_latest: bool
    content_type: Optional[str] = None
    metadata: Optional[Dict[str, str]] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            'version_id': self.version_id,
            'bucket': self.bucket,
            'key': self.key,
            'size': self.size,
            'md5': self.md5,
            'etag': self.etag,
            'block_index': self.block_index,
            'created_at': self.created_at,
            'is_latest': self.is_latest,
            'content_type': self.content_type,
            'metadata': self.metadata or {}
        }


class VersionManager:
    def __init__(self, config: Config, connection_pool=None):
        self._config = config
        self._db_path = config.metadata_db_path
        self._max_versions = config.max_versions_per_object
        self._connection_pool = connection_pool
        import threading
        self._local = threading.local()

    @contextmanager
    def _get_connection(self):
        if self._connection_pool:
            with self._connection_pool.get_connection() as conn:
                yield conn
        else:
            import threading
            if not hasattr(self._local, 'conn'):
                self._local.conn = sqlite3.connect(
                    self._db_path,
                    check_same_thread=False,
                    isolation_level=None
                )
                self._local.conn.execute("PRAGMA journal_mode=WAL")
                self._local.conn.execute("PRAGMA synchronous=NORMAL")
                self._local.conn.execute("PRAGMA busy_timeout=30000")
                self._local.conn.row_factory = sqlite3.Row
            yield self._local.conn

    def _init_db(self) -> None:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS object_versions (
                    version_id TEXT PRIMARY KEY NOT NULL,
                    bucket TEXT NOT NULL,
                    key TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    md5 TEXT NOT NULL,
                    etag TEXT NOT NULL,
                    content_type TEXT,
                    created_at REAL NOT NULL,
                    is_latest INTEGER NOT NULL DEFAULT 0,
                    metadata TEXT,
                    block_index TEXT NOT NULL
                )
            ''')
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_versions_bucket_key 
                ON object_versions(bucket, key, created_at DESC)
            ''')
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_versions_is_latest 
                ON object_versions(bucket, key, is_latest)
            ''')
            conn.commit()

    def _generate_version_id(self) -> str:
        import uuid
        return 'v-' + uuid.uuid4().hex[:16] + '-' + str(int(time.time() * 1000))

    def create_version(
        self,
        bucket: str,
        key: str,
        size: int,
        md5: str,
        etag: str,
        block_index: List[Dict[str, Any]],
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> ObjectVersion:
        version_id = self._generate_version_id()
        now = time.time()

        with self._get_connection() as conn:
            cursor = conn.cursor()

            cursor.execute('''
                UPDATE object_versions SET is_latest = 0
                WHERE bucket = ? AND key = ? AND is_latest = 1
            ''', (bucket, key))

            cursor.execute('''
                INSERT INTO object_versions 
                (version_id, bucket, key, size, md5, etag, content_type, 
                 created_at, is_latest, metadata, block_index)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            ''', (
                version_id, bucket, key, size, md5, etag, content_type,
                now,
                json.dumps(metadata or {}),
                json.dumps(block_index)
            ))

            cursor.execute('''
                SELECT COUNT(*) FROM object_versions WHERE bucket = ? AND key = ?
            ''', (bucket, key))
            version_count = cursor.fetchone()[0]

            if version_count > self._max_versions:
                cursor.execute('''
                    SELECT version_id FROM object_versions 
                    WHERE bucket = ? AND key = ? 
                    ORDER BY created_at ASC 
                    LIMIT ?
                ''', (bucket, key, version_count - self._max_versions))

                for row in cursor.fetchall():
                    old_version_id = row[0]
                    cursor.execute('''
                        DELETE FROM object_versions WHERE version_id = ?
                    ''', (old_version_id,))

            conn.commit()

            return ObjectVersion(
                version_id=version_id,
                bucket=bucket,
                key=key,
                size=size,
                md5=md5,
                etag=etag,
                block_index=block_index,
                created_at=now,
                is_latest=True,
                content_type=content_type,
                metadata=metadata
            )

    def get_version(self, version_id: str) -> Optional[ObjectVersion]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM object_versions WHERE version_id = ?
            ''', (version_id,))
            row = cursor.fetchone()
            if row is None:
                return None
            return self._row_to_version(dict(row))

    def get_latest_version(self, bucket: str, key: str) -> Optional[ObjectVersion]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM object_versions 
                WHERE bucket = ? AND key = ? AND is_latest = 1
            ''', (bucket, key))
            row = cursor.fetchone()
            if row is None:
                return None
            return self._row_to_version(dict(row))

    def list_versions(
        self,
        bucket: str,
        key: str,
        limit: int = 100
    ) -> List[ObjectVersion]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM object_versions 
                WHERE bucket = ? AND key = ? 
                ORDER BY created_at DESC 
                LIMIT ?
            ''', (bucket, key, limit))
            return [self._row_to_version(dict(row)) for row in cursor.fetchall()]

    def delete_version(self, version_id: str) -> bool:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT bucket, key, is_latest FROM object_versions WHERE version_id = ?
            ''', (version_id,))
            row = cursor.fetchone()
            if row is None:
                return False

            bucket, key, is_latest = row

            cursor.execute('''
                DELETE FROM object_versions WHERE version_id = ?
            ''', (version_id,))

            if is_latest:
                cursor.execute('''
                    SELECT version_id FROM object_versions 
                    WHERE bucket = ? AND key = ? 
                    ORDER BY created_at DESC 
                    LIMIT 1
                ''', (bucket, key))
                latest_row = cursor.fetchone()
                if latest_row:
                    cursor.execute('''
                        UPDATE object_versions SET is_latest = 1 WHERE version_id = ?
                    ''', (latest_row[0],))

            conn.commit()
            return True

    def restore_version(self, version_id: str) -> Optional[ObjectMetadata]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM object_versions WHERE version_id = ?
            ''', (version_id,))
            row = cursor.fetchone()
            if row is None:
                return None

            version = self._row_to_version(dict(row))

            cursor.execute('''
                UPDATE object_versions SET is_latest = 0
                WHERE bucket = ? AND key = ? AND is_latest = 1
            ''', (version.bucket, version.key))

            new_version = self.create_version(
                bucket=version.bucket,
                key=version.key,
                size=version.size,
                md5=version.md5,
                etag=version.etag,
                block_index=version.block_index,
                content_type=version.content_type,
                metadata=version.metadata
            )

            conn.commit()

            return ObjectMetadata(
                bucket=new_version.bucket,
                key=new_version.key,
                size=new_version.size,
                md5=new_version.md5,
                etag=new_version.etag,
                content_type=new_version.content_type,
                created_at=new_version.created_at,
                updated_at=new_version.created_at,
                metadata=new_version.metadata or {},
                block_index=new_version.block_index
            )

    def get_version_block_hashes(self, version_id: str) -> List[str]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT block_index FROM object_versions WHERE version_id = ?
            ''', (version_id,))
            row = cursor.fetchone()
            if row is None:
                return []
            block_index = json.loads(row[0])
            return [b['hash'] for b in block_index if 'hash' in b]

    def _row_to_version(self, data: Dict[str, Any]) -> ObjectVersion:
        return ObjectVersion(
            version_id=data['version_id'],
            bucket=data['bucket'],
            key=data['key'],
            size=data['size'],
            md5=data['md5'],
            etag=data['etag'],
            block_index=json.loads(data['block_index']),
            created_at=data['created_at'],
            is_latest=bool(data['is_latest']),
            content_type=data.get('content_type'),
            metadata=json.loads(data['metadata']) if data.get('metadata') else {}
        )

    def close(self) -> None:
        if hasattr(self._local, 'conn'):
            try:
                self._local.conn.close()
            except Exception:
                pass
