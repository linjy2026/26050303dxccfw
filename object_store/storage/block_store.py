import os
import hashlib
import shutil
from typing import Optional, BinaryIO
from contextlib import contextmanager
import threading
from concurrent.futures import ThreadPoolExecutor

from object_store.config import Config


class BlockStore:
    def __init__(self, config: Config):
        self._config = config
        self._blocks_path = config.blocks_path
        self._lock = threading.RLock()
        self._executor = ThreadPoolExecutor(max_workers=8)
        os.makedirs(self._blocks_path, exist_ok=True)

    def _get_block_path(self, block_hash: str) -> str:
        level1 = block_hash[:2]
        level2 = block_hash[2:4]
        dir_path = os.path.join(self._blocks_path, level1, level2)
        os.makedirs(dir_path, exist_ok=True)
        return os.path.join(dir_path, block_hash)

    def store_block(self, data: bytes) -> str:
        block_hash = hashlib.sha256(data).hexdigest()
        block_path = self._get_block_path(block_hash)
        with self._lock:
            if not os.path.exists(block_path):
                temp_path = block_path + ".tmp"
                with open(temp_path, 'wb') as f:
                    f.write(data)
                os.replace(temp_path, block_path)
        return block_hash

    async def store_block_async(self, data: bytes) -> str:
        import asyncio
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(self._executor, self.store_block, data)

    def get_block(self, block_hash: str) -> Optional[bytes]:
        block_path = self._get_block_path(block_hash)
        if not os.path.exists(block_path):
            return None
        try:
            with open(block_path, 'rb') as f:
                return f.read()
        except Exception:
            return None

    async def get_block_async(self, block_hash: str) -> Optional[bytes]:
        import asyncio
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(self._executor, self.get_block, block_hash)

    @contextmanager
    def get_block_stream(self, block_hash: str) -> Optional[BinaryIO]:
        block_path = self._get_block_path(block_hash)
        if not os.path.exists(block_path):
            yield None
            return
        try:
            with open(block_path, 'rb') as f:
                yield f
        except Exception:
            yield None

    def block_exists(self, block_hash: str) -> bool:
        block_path = self._get_block_path(block_hash)
        return os.path.exists(block_path)

    def get_block_size(self, block_hash: str) -> Optional[int]:
        block_path = self._get_block_path(block_hash)
        if not os.path.exists(block_path):
            return None
        try:
            return os.path.getsize(block_path)
        except Exception:
            return None

    def delete_block(self, block_hash: str) -> bool:
        block_path = self._get_block_path(block_hash)
        if not os.path.exists(block_path):
            return False
        try:
            os.remove(block_path)
            return True
        except Exception:
            return False

    def list_all_block_hashes(self) -> list:
        block_hashes = []
        for root, dirs, files in os.walk(self._blocks_path):
            for filename in files:
                if not filename.endswith('.tmp'):
                    block_hashes.append(filename)
        return block_hashes

    def get_block_path_by_hash(self, block_hash: str) -> str:
        return self._get_block_path(block_hash)

    def close(self) -> None:
        self._executor.shutdown(wait=False)
