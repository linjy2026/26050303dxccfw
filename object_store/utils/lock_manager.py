import os
import time
import threading
import hashlib
from typing import Optional, Dict
from contextlib import contextmanager
from enum import Enum


class LockAcquisitionError(Exception):
    pass


class LockType(Enum):
    OBJECT = "object"
    UPLOAD = "upload"
    BUCKET = "bucket"


class LockManager:
    def __init__(self, lock_dir: str, timeout_seconds: float = 30.0):
        self._lock_dir = lock_dir
        self._timeout_seconds = timeout_seconds
        self._local_locks: Dict[str, threading.Lock] = {}
        self._lock_map_lock = threading.Lock()
        os.makedirs(self._lock_dir, exist_ok=True)

    def _get_lock_key(self, lock_type: LockType, *args) -> str:
        key_parts = [lock_type.value] + list(args)
        key_str = "/".join(key_parts)
        return hashlib.sha256(key_str.encode()).hexdigest()[:16]

    def _get_local_lock(self, key: str) -> threading.Lock:
        with self._lock_map_lock:
            if key not in self._local_locks:
                self._local_locks[key] = threading.Lock()
            return self._local_locks[key]

    @contextmanager
    def acquire_object_lock(self, bucket: str, key: str, timeout: Optional[float] = None):
        lock_key = self._get_lock_key(LockType.OBJECT, bucket, key)
        local_lock = self._get_local_lock(lock_key)
        timeout = timeout or self._timeout_seconds
        acquired = local_lock.acquire(timeout=timeout)
        if not acquired:
            raise LockAcquisitionError(
                f"Failed to acquire lock for object {bucket}/{key} after {timeout}s"
            )
        try:
            yield
        finally:
            local_lock.release()

    @contextmanager
    def acquire_upload_lock(self, upload_id: str, timeout: Optional[float] = None):
        lock_key = self._get_lock_key(LockType.UPLOAD, upload_id)
        local_lock = self._get_local_lock(lock_key)
        timeout = timeout or self._timeout_seconds
        acquired = local_lock.acquire(timeout=timeout)
        if not acquired:
            raise LockAcquisitionError(
                f"Failed to acquire lock for upload {upload_id} after {timeout}s"
            )
        try:
            yield
        finally:
            local_lock.release()

    @contextmanager
    def acquire_bucket_lock(self, bucket: str, timeout: Optional[float] = None):
        lock_key = self._get_lock_key(LockType.BUCKET, bucket)
        local_lock = self._get_local_lock(lock_key)
        timeout = timeout or self._timeout_seconds
        acquired = local_lock.acquire(timeout=timeout)
        if not acquired:
            raise LockAcquisitionError(
                f"Failed to acquire lock for bucket {bucket} after {timeout}s"
            )
        try:
            yield
        finally:
            local_lock.release()
