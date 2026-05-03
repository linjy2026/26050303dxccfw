import asyncio
import time
import os
from typing import Optional, Set, List
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor
import threading

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, UploadStatus


@dataclass
class GCStats:
    run_time: float
    total_blocks: int
    referenced_blocks: int
    orphan_blocks: int
    deleted_blocks: int
    deleted_upload_sessions: int
    errors: int


class GarbageCollector:
    def __init__(
        self,
        config: Config,
        block_store: BlockStore,
        meta_store: MetaStore
    ):
        self._config = config
        self._block_store = block_store
        self._meta_store = meta_store
        self._executor = ThreadPoolExecutor(max_workers=4)
        self._running = False
        self._gc_task: Optional[asyncio.Task] = None
        self._lock = threading.Lock()
        self._last_stats: Optional[GCStats] = None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._gc_task = asyncio.create_task(self._gc_loop())

    async def stop(self) -> None:
        self._running = False
        if self._gc_task is not None:
            self._gc_task.cancel()
            try:
                await self._gc_task
            except asyncio.CancelledError:
                pass
        self._executor.shutdown(wait=False)

    async def _gc_loop(self) -> None:
        while self._running:
            try:
                await self.run_gc()
            except Exception:
                pass
            for _ in range(self._config.gc_interval_seconds):
                if not self._running:
                    break
                await asyncio.sleep(1)

    async def run_gc(self) -> GCStats:
        with self._lock:
            start_time = time.time()
            loop = asyncio.get_event_loop()
            all_block_hashes: Set[str] = set()
            try:
                all_block_hashes = await loop.run_in_executor(
                    self._executor, self._block_store.list_all_block_hashes
                )
            except Exception:
                pass
            total_blocks = len(all_block_hashes)
            referenced_blocks: Set[str] = set()
            try:
                referenced_blocks = self._meta_store.get_all_block_references()
            except Exception:
                pass
            orphan_blocks = all_block_hashes - referenced_blocks
            deleted_blocks = 0
            errors = 0
            for block_hash in orphan_blocks:
                try:
                    def delete_block():
                        block_path = self._block_store.get_block_path_by_hash(block_hash)
                        if os.path.exists(block_path):
                            block_mtime = os.path.getmtime(block_path)
                            if time.time() - block_mtime > self._config.orphan_block_ttl_seconds:
                                return self._block_store.delete_block(block_hash)
                        return False
                    deleted = await loop.run_in_executor(self._executor, delete_block)
                    if deleted:
                        deleted_blocks += 1
                except Exception:
                    errors += 1
            deleted_upload_sessions = 0
            try:
                expired_sessions = self._meta_store.list_expired_upload_sessions(
                    self._config.upload_session_ttl_seconds
                )
                for session in expired_sessions:
                    try:
                        self._meta_store.delete_upload_session(session.upload_id)
                        deleted_upload_sessions += 1
                    except Exception:
                        errors += 1
            except Exception:
                errors += 1
            run_time = time.time() - start_time
            stats = GCStats(
                run_time=run_time,
                total_blocks=total_blocks,
                referenced_blocks=len(referenced_blocks),
                orphan_blocks=len(orphan_blocks),
                deleted_blocks=deleted_blocks,
                deleted_upload_sessions=deleted_upload_sessions,
                errors=errors
            )
            self._last_stats = stats
            return stats

    def get_last_stats(self) -> Optional[GCStats]:
        return self._last_stats

    def is_running(self) -> bool:
        return self._running
