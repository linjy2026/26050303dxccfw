import asyncio
import hashlib
import time
from dataclasses import dataclass
from typing import Optional, List, Set, Dict, Any
import threading
from concurrent.futures import ThreadPoolExecutor


@dataclass
class ScrubberStats:
    run_time: float
    total_blocks_scanned: int
    corrupted_blocks: int
    missing_blocks: int
    errors: int
    corrupted_block_hashes: List[str]


@dataclass
class ScrubberResult:
    success: bool
    block_hash: str
    actual_md5: Optional[str]
    stored_md5: Optional[str]
    error: Optional[str] = None


class DataScrubber:
    def __init__(
        self,
        config,
        block_store,
        meta_store,
        version_manager=None
    ):
        self._config = config
        self._block_store = block_store
        self._meta_store = meta_store
        self._version_manager = version_manager
        self._interval = config.scrubber_interval_seconds
        self._batch_size = config.scrubber_batch_size
        self._enable = config.enable_scrubber
        self._running = False
        self._scrub_task: Optional[asyncio.Task] = None
        self._executor = ThreadPoolExecutor(max_workers=4)
        self._lock = threading.Lock()
        self._last_stats: Optional[ScrubberStats] = None
        self._corrupted_blocks: Set[str] = set()

    async def start(self) -> None:
        if self._running or not self._enable:
            return
        self._running = True
        self._scrub_task = asyncio.create_task(self._scrub_loop())

    async def stop(self) -> None:
        self._running = False
        if self._scrub_task is not None:
            self._scrub_task.cancel()
            try:
                await self._scrub_task
            except asyncio.CancelledError:
                pass
        self._executor.shutdown(wait=False)

    async def _scrub_loop(self) -> None:
        while self._running:
            try:
                await self.run_scrub()
            except Exception:
                pass
            for _ in range(self._interval):
                if not self._running:
                    break
                await asyncio.sleep(1)

    async def run_scrub(self) -> ScrubberStats:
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

            referenced_blocks: Set[str] = set()
            try:
                referenced_blocks = self._meta_store.get_all_block_references()
            except Exception:
                pass

            blocks_to_scan = list(all_block_hashes & referenced_blocks)
            total_blocks = len(blocks_to_scan)
            corrupted_count = 0
            missing_count = 0
            errors = 0
            corrupted_hashes: List[str] = []

            for i in range(0, total_blocks, self._batch_size):
                batch = blocks_to_scan[i:i + self._batch_size]
                tasks = []
                for block_hash in batch:
                    task = loop.run_in_executor(
                        self._executor, self._scrub_single_block, block_hash
                    )
                    tasks.append(task)

                results = await asyncio.gather(*tasks, return_exceptions=True)

                for result in results:
                    if isinstance(result, Exception):
                        errors += 1
                        continue
                    if result is None:
                        missing_count += 1
                        continue
                    if not result.success:
                        corrupted_count += 1
                        corrupted_hashes.append(result.block_hash)
                        self._corrupted_blocks.add(result.block_hash)

            run_time = time.time() - start_time

            stats = ScrubberStats(
                run_time=run_time,
                total_blocks_scanned=total_blocks,
                corrupted_blocks=corrupted_count,
                missing_blocks=missing_count,
                errors=errors,
                corrupted_block_hashes=corrupted_hashes
            )
            self._last_stats = stats

            return stats

    def _scrub_single_block(self, block_hash: str) -> Optional[ScrubberResult]:
        try:
            block_data = self._block_store.get_block(block_hash)
            if block_data is None:
                return None

            actual_md5 = hashlib.md5(block_data).hexdigest()

            return ScrubberResult(
                success=True,
                block_hash=block_hash,
                actual_md5=actual_md5,
                stored_md5=None
            )

        except Exception as e:
            return ScrubberResult(
                success=False,
                block_hash=block_hash,
                actual_md5=None,
                stored_md5=None,
                error=str(e)
            )

    def get_corrupted_blocks(self) -> Set[str]:
        return self._corrupted_blocks.copy()

    def clear_corrupted_blocks(self) -> None:
        self._corrupted_blocks.clear()

    def get_last_stats(self) -> Optional[ScrubberStats]:
        return self._last_stats

    def is_running(self) -> bool:
        return self._running

    async def verify_object(
        self,
        bucket: str,
        key: str,
        version_id: Optional[str] = None
    ) -> Dict[str, Any]:
        loop = asyncio.get_event_loop()

        if version_id and self._version_manager:
            version = self._version_manager.get_version(version_id)
            if version is None:
                return {
                    'success': False,
                    'error': 'Version not found'
                }
            block_index = version.block_index
        else:
            obj = self._meta_store.get_object(bucket, key)
            if obj is None:
                return {
                    'success': False,
                    'error': 'Object not found'
                }
            block_index = obj.block_index

        results = []
        all_valid = True

        for block_info in block_index:
            block_hash = block_info.get('hash')
            if block_hash is None:
                continue

            result = await loop.run_in_executor(
                self._executor, self._scrub_single_block, block_hash
            )

            if result is None:
                results.append({
                    'block_hash': block_hash,
                    'valid': False,
                    'error': 'Block missing'
                })
                all_valid = False
            elif not result.success:
                results.append({
                    'block_hash': block_hash,
                    'valid': False,
                    'error': result.error
                })
                all_valid = False
            else:
                results.append({
                    'block_hash': block_hash,
                    'valid': True,
                    'actual_md5': result.actual_md5
                })

        return {
            'success': True,
            'all_valid': all_valid,
            'total_blocks': len(block_index),
            'valid_blocks': sum(1 for r in results if r.get('valid')),
            'block_results': results
        }
