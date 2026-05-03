import sqlite3
import json
import time
import threading
from dataclasses import dataclass, asdict
from typing import Optional, List, Dict, Any, Set
from contextlib import contextmanager
from enum import Enum

from object_store.config import Config
from object_store.utils.connection_pool import ConnectionPool, ReadWriteLock


class UploadStatus(Enum):
    INITIATED = "initiated"
    UPLOADING = "uploading"
    COMPLETED = "completed"
    ABORTED = "aborted"


@dataclass
class PartInfo:
    part_number: int
    block_hash: str
    size: int
    md5: str
    etag: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'PartInfo':
        return cls(
            part_number=data['part_number'],
            block_hash=data['block_hash'],
            size=data['size'],
            md5=data['md5'],
            etag=data['etag']
        )


@dataclass
class UploadSession:
    upload_id: str
    bucket: str
    key: str
    total_size: Optional[int]
    total_parts: Optional[int]
    block_size: int
    status: UploadStatus
    created_at: float
    updated_at: float
    metadata: Dict[str, str]
    parts: Dict[int, PartInfo]

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data['status'] = self.status.value
        data['parts'] = {str(k): v.to_dict() for k, v in self.parts.items()}
        return data

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UploadSession':
        parts = {}
        if 'parts' in data:
            for k, v in data['parts'].items():
                parts[int(k)] = PartInfo.from_dict(v)
        return cls(
            upload_id=data['upload_id'],
            bucket=data['bucket'],
            key=data['key'],
            total_size=data.get('total_size'),
            total_parts=data.get('total_parts'),
            block_size=data['block_size'],
            status=UploadStatus(data['status']),
            created_at=data['created_at'],
            updated_at=data['updated_at'],
            metadata=data.get('metadata', {}),
            parts=parts
        )


@dataclass
class ObjectMetadata:
    bucket: str
    key: str
    size: int
    md5: str
    etag: str
    content_type: Optional[str]
    created_at: float
    updated_at: float
    metadata: Dict[str, str]
    block_index: List[Dict[str, Any]]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ObjectMetadata':
        return cls(
            bucket=data['bucket'],
            key=data['key'],
            size=data['size'],
            md5=data['md5'],
            etag=data['etag'],
            content_type=data.get('content_type'),
            created_at=data['created_at'],
            updated_at=data['updated_at'],
            metadata=data.get('metadata', {}),
            block_index=data.get('block_index', [])
        )


class MetaStore:
    def __init__(self, config: Config):
        self._config = config
        self._db_path = config.metadata_db_path
        self._pool_size = config.connection_pool_size

        self._connection_pool = ConnectionPool(
            db_path=self._db_path,
            pool_size=self._pool_size
        )

        self._rw_lock = ReadWriteLock()

        self._init_db()

    def _init_db(self):
        with self._connection_pool.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS objects (
                    bucket TEXT NOT NULL,
                    key TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    md5 TEXT NOT NULL,
                    etag TEXT NOT NULL,
                    content_type TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    metadata TEXT,
                    block_index TEXT NOT NULL,
                    PRIMARY KEY (bucket, key)
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS upload_sessions (
                    upload_id TEXT PRIMARY KEY NOT NULL,
                    bucket TEXT NOT NULL,
                    key TEXT NOT NULL,
                    total_size INTEGER,
                    total_parts INTEGER,
                    block_size INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    metadata TEXT,
                    parts TEXT
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS buckets (
                    name TEXT PRIMARY KEY NOT NULL,
                    created_at REAL NOT NULL,
                    metadata TEXT
                )
            ''')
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
                CREATE INDEX IF NOT EXISTS idx_uploads_bucket_key 
                ON upload_sessions(bucket, key, status)
            ''')
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_objects_bucket 
                ON objects(bucket)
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

    @contextmanager
    def _get_read_connection(self):
        with self._rw_lock.acquire_read():
            with self._connection_pool.get_connection() as conn:
                yield conn

    @contextmanager
    def _get_write_connection(self):
        with self._rw_lock.acquire_write():
            with self._connection_pool.get_connection() as conn:
                yield conn

    def create_upload_session(
        self,
        upload_id: str,
        bucket: str,
        key: str,
        block_size: int,
        total_size: Optional[int] = None,
        total_parts: Optional[int] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> UploadSession:
        now = time.time()
        session = UploadSession(
            upload_id=upload_id,
            bucket=bucket,
            key=key,
            total_size=total_size,
            total_parts=total_parts,
            block_size=block_size,
            status=UploadStatus.INITIATED,
            created_at=now,
            updated_at=now,
            metadata=metadata or {},
            parts={}
        )
        with self._get_write_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO upload_sessions 
                (upload_id, bucket, key, total_size, total_parts, block_size, 
                 status, created_at, updated_at, metadata, parts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                upload_id, bucket, key, total_size, total_parts, block_size,
                session.status.value, now, now,
                json.dumps(session.metadata) if session.metadata else '{}',
                json.dumps({})
            ))
            conn.commit()
        return session

    def get_upload_session(self, upload_id: str) -> Optional[UploadSession]:
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM upload_sessions WHERE upload_id = ?
            ''', (upload_id,))
            row = cursor.fetchone()
            if row is None:
                return None
            data = dict(row)
            data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
            data['parts'] = json.loads(data['parts']) if data['parts'] else {}
            return UploadSession.from_dict(data)

    def update_upload_session(self, session: UploadSession) -> bool:
        session.updated_at = time.time()
        with self._get_write_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE upload_sessions SET
                    total_size = ?,
                    total_parts = ?,
                    status = ?,
                    updated_at = ?,
                    metadata = ?,
                    parts = ?
                WHERE upload_id = ?
            ''', (
                session.total_size,
                session.total_parts,
                session.status.value,
                session.updated_at,
                json.dumps(session.metadata),
                json.dumps({str(k): v.to_dict() for k, v in session.parts.items()}),
                session.upload_id
            ))
            conn.commit()
            return cursor.rowcount > 0

    def delete_upload_session(self, upload_id: str) -> bool:
        with self._get_write_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                DELETE FROM upload_sessions WHERE upload_id = ?
            ''', (upload_id,))
            conn.commit()
            return cursor.rowcount > 0

    def list_expired_upload_sessions(self, ttl_seconds: float) -> List[UploadSession]:
        cutoff = time.time() - ttl_seconds
        sessions = []
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM upload_sessions 
                WHERE updated_at < ? AND status IN (?, ?)
            ''', (cutoff, UploadStatus.INITIATED.value, UploadStatus.UPLOADING.value))
            for row in cursor.fetchall():
                data = dict(row)
                data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
                data['parts'] = json.loads(data['parts']) if data['parts'] else {}
                sessions.append(UploadSession.from_dict(data))
        return sessions

    def put_object(
        self,
        bucket: str,
        key: str,
        size: int,
        md5: str,
        etag: str,
        block_index: List[Dict[str, Any]],
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> ObjectMetadata:
        now = time.time()
        obj = ObjectMetadata(
            bucket=bucket,
            key=key,
            size=size,
            md5=md5,
            etag=etag,
            content_type=content_type,
            created_at=now,
            updated_at=now,
            metadata=metadata or {},
            block_index=block_index
        )
        with self._get_write_connection() as conn:
            cursor = conn.cursor()
            existing = cursor.execute('''
                SELECT created_at FROM objects WHERE bucket = ? AND key = ?
            ''', (bucket, key)).fetchone()
            if existing:
                obj.created_at = existing[0]

            cursor.execute('''
                INSERT OR REPLACE INTO objects
                (bucket, key, size, md5, etag, content_type, 
                 created_at, updated_at, metadata, block_index)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                bucket, key, size, md5, etag, content_type,
                obj.created_at, obj.updated_at,
                json.dumps(obj.metadata) if obj.metadata else '{}',
                json.dumps(obj.block_index)
            ))

            if self._config.enable_versioning:
                cursor.execute('''
                    UPDATE object_versions SET is_latest = 0
                    WHERE bucket = ? AND key = ? AND is_latest = 1
                ''', (bucket, key))

                import uuid
                version_id = 'v-' + uuid.uuid4().hex[:16] + '-' + str(int(now * 1000))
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

                if version_count > self._config.max_versions_per_object:
                    cursor.execute('''
                        SELECT version_id FROM object_versions 
                        WHERE bucket = ? AND key = ? 
                        ORDER BY created_at ASC 
                        LIMIT ?
                    ''', (bucket, key, version_count - self._config.max_versions_per_object))

                    for row in cursor.fetchall():
                        old_version_id = row[0]
                        cursor.execute('''
                            DELETE FROM object_versions WHERE version_id = ?
                        ''', (old_version_id,))

            conn.commit()
        return obj

    def get_object(self, bucket: str, key: str) -> Optional[ObjectMetadata]:
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM objects WHERE bucket = ? AND key = ?
            ''', (bucket, key))
            row = cursor.fetchone()
            if row is None:
                return None
            data = dict(row)
            data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
            data['block_index'] = json.loads(data['block_index']) if data['block_index'] else []
            return ObjectMetadata.from_dict(data)

    def delete_object(self, bucket: str, key: str) -> Optional[ObjectMetadata]:
        obj = self.get_object(bucket, key)
        if obj is None:
            return None
        with self._get_write_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                DELETE FROM objects WHERE bucket = ? AND key = ?
            ''', (bucket, key))
            conn.commit()
        return obj

    def list_objects(self, bucket: str, prefix: str = '', limit: int = 1000) -> List[ObjectMetadata]:
        objects = []
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            if prefix:
                cursor.execute('''
                    SELECT * FROM objects WHERE bucket = ? AND key LIKE ?
                    ORDER BY key LIMIT ?
                ''', (bucket, prefix + '%', limit))
            else:
                cursor.execute('''
                    SELECT * FROM objects WHERE bucket = ?
                    ORDER BY key LIMIT ?
                ''', (bucket, limit))
            for row in cursor.fetchall():
                data = dict(row)
                data['metadata'] = json.loads(data['metadata']) if data['metadata'] else {}
                data['block_index'] = json.loads(data['block_index']) if data['block_index'] else []
                objects.append(ObjectMetadata.from_dict(data))
        return objects

    def get_object_block_hashes(self, bucket: str, key: str) -> Set[str]:
        block_hashes = set()
        obj = self.get_object(bucket, key)
        if obj is None:
            return block_hashes
        for block_info in obj.block_index:
            if 'hash' in block_info:
                block_hashes.add(block_info['hash'])
        return block_hashes

    def is_block_referenced_elsewhere(
        self,
        block_hash: str,
        exclude_bucket: Optional[str] = None,
        exclude_key: Optional[str] = None
    ) -> bool:
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            if exclude_bucket and exclude_key:
                cursor.execute('''
                    SELECT block_index FROM objects 
                    WHERE NOT (bucket = ? AND key = ?)
                ''', (exclude_bucket, exclude_key))
            else:
                cursor.execute('SELECT block_index FROM objects')
            for row in cursor.fetchall():
                try:
                    block_index = json.loads(row[0])
                    for block_info in block_index:
                        if block_info.get('hash') == block_hash:
                            return True
                except Exception:
                    pass

            cursor.execute('''
                SELECT block_index FROM object_versions
            ''')
            for row in cursor.fetchall():
                try:
                    block_index = json.loads(row[0])
                    for block_info in block_index:
                        if block_info.get('hash') == block_hash:
                            return True
                except Exception:
                    pass

            cursor.execute('SELECT parts FROM upload_sessions')
            for row in cursor.fetchall():
                try:
                    parts = json.loads(row[0])
                    for part_data in parts.values():
                        if part_data.get('block_hash') == block_hash:
                            return True
                except Exception:
                    pass
        return False

    def get_all_block_references(self) -> set:
        block_hashes = set()
        with self._get_read_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT block_index FROM objects
            ''')
            for row in cursor.fetchall():
                try:
                    block_index = json.loads(row[0])
                    for block_info in block_index:
                        if 'hash' in block_info:
                            block_hashes.add(block_info['hash'])
                except Exception:
                    pass

            cursor.execute('''
                SELECT block_index FROM object_versions
            ''')
            for row in cursor.fetchall():
                try:
                    block_index = json.loads(row[0])
                    for block_info in block_index:
                        if 'hash' in block_info:
                            block_hashes.add(block_info['hash'])
                except Exception:
                    pass

            cursor.execute('''
                SELECT parts FROM upload_sessions
            ''')
            for row in cursor.fetchall():
                try:
                    parts = json.loads(row[0])
                    for part_data in parts.values():
                        if 'block_hash' in part_data:
                            block_hashes.add(part_data['block_hash'])
                except Exception:
                    pass
        return block_hashes

    def get_stats(self) -> dict:
        return self._connection_pool.get_stats()

    def close(self) -> None:
        self._connection_pool.close()
