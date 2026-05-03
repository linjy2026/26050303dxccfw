import asyncio
import os
from typing import Optional, Dict, Any, AsyncIterator
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, ObjectMetadata
from object_store.utils.progress import ProgressTracker, DownloadStatus
from object_store.utils.memory_map import MemoryMappedWriter
from object_store.utils.helpers import generate_id


@dataclass
class ChunkedResponse:
    download_id: str
    total_size: int
    content_type: Optional[str]
    etag: str
    md5: str


class DownloadManager:
    def __init__(
        self,
        config: Config,
        block_store: BlockStore,
        meta_store: MetaStore,
        progress_tracker: ProgressTracker
    ):
        self._config = config
        self._block_store = block_store
        self._meta_store = meta_store
        self._progress_tracker = progress_tracker
        self._executor = ThreadPoolExecutor(max_workers=8)

    def get_object_metadata(self, bucket: str, key: str) -> Optional[ObjectMetadata]:
        return self._meta_store.get_object(bucket, key)

    async def download_to_file(
        self,
        bucket: str,
        key: str,
        dest_path: str,
        use_mmap: bool = True,
        download_id: Optional[str] = None
    ) -> bool:
        metadata = self._meta_store.get_object(bucket, key)
        if metadata is None:
            return False
        if download_id is None:
            download_id = 'dl-' + generate_id()
        self._progress_tracker.create_download_progress(
            download_id=download_id,
            bucket=bucket,
            key=key,
            total_size=metadata.size
        )
        self._progress_tracker.update_download_progress(
            download_id=download_id,
            status=DownloadStatus.DOWNLOADING
        )
        try:
            loop = asyncio.get_event_loop()
            if use_mmap and metadata.size > 0:
                def download_mmap():
                    with MemoryMappedWriter(dest_path, metadata.size) as writer:
                        written = 0
                        for block_info in metadata.block_index:
                            block_data = self._block_store.get_block(block_info['hash'])
                            if block_data is None:
                                return False, 0
                            writer.write(block_data)
                            written += len(block_data)
                    return True, written
                result, downloaded = await loop.run_in_executor(self._executor, download_mmap)
            else:
                def download_direct():
                    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
                    written = 0
                    with open(dest_path, 'wb') as f:
                        for block_info in metadata.block_index:
                            block_data = self._block_store.get_block(block_info['hash'])
                            if block_data is None:
                                return False, 0
                            f.write(block_data)
                            written += len(block_data)
                    return True, written
                result, downloaded = await loop.run_in_executor(self._executor, download_direct)
            if result:
                self._progress_tracker.update_download_progress(
                    download_id=download_id,
                    downloaded_size=downloaded,
                    status=DownloadStatus.COMPLETED
                )
                return True
            else:
                self._progress_tracker.update_download_progress(
                    download_id=download_id,
                    status=DownloadStatus.FAILED,
                    error_message='Failed to download blocks'
                )
                return False
        except Exception as e:
            self._progress_tracker.update_download_progress(
                download_id=download_id,
                status=DownloadStatus.FAILED,
                error_message=str(e)
            )
            if os.path.exists(dest_path):
                try:
                    os.remove(dest_path)
                except Exception:
                    pass
            return False

    async def stream_object(
        self,
        bucket: str,
        key: str,
        chunk_size: int = 8192,
        range_start: Optional[int] = None,
        range_end: Optional[int] = None,
        download_id: Optional[str] = None
    ) -> AsyncIterator[bytes]:
        metadata = self._meta_store.get_object(bucket, key)
        if metadata is None:
            return
        if range_start is None:
            range_start = 0
        if range_end is None or range_end >= metadata.size:
            range_end = metadata.size - 1
        if range_start > range_end:
            return
        if download_id is None:
            download_id = 'dl-' + generate_id()
        total_size = range_end - range_start + 1
        self._progress_tracker.create_download_progress(
            download_id=download_id,
            bucket=bucket,
            key=key,
            total_size=total_size
        )
        self._progress_tracker.update_download_progress(
            download_id=download_id,
            status=DownloadStatus.DOWNLOADING
        )
        downloaded = 0
        try:
            loop = asyncio.get_event_loop()
            for block_info in metadata.block_index:
                block_offset = block_info['offset']
                block_size = block_info['size']
                block_end = block_offset + block_size - 1
                if block_end < range_start:
                    continue
                if block_offset > range_end:
                    break
                read_start_in_block = max(0, range_start - block_offset)
                read_end_in_block = min(block_size - 1, range_end - block_offset)
                def get_block_data():
                    return self._block_store.get_block(block_info['hash'])
                block_data = await loop.run_in_executor(self._executor, get_block_data)
                if block_data is None:
                    self._progress_tracker.update_download_progress(
                        download_id=download_id,
                        status=DownloadStatus.FAILED,
                        error_message='Block data missing'
                    )
                    return
                chunk = block_data[read_start_in_block:read_end_in_block + 1]
                pos = 0
                while pos < len(chunk):
                    end = min(pos + chunk_size, len(chunk))
                    yield chunk[pos:end]
                    downloaded += (end - pos)
                    self._progress_tracker.update_download_progress(
                        download_id=download_id,
                        downloaded_size=downloaded
                    )
                    pos = end
            self._progress_tracker.update_download_progress(
                download_id=download_id,
                downloaded_size=total_size,
                status=DownloadStatus.COMPLETED
            )
        except Exception as e:
            self._progress_tracker.update_download_progress(
                download_id=download_id,
                status=DownloadStatus.FAILED,
                error_message=str(e)
            )
            raise

    def get_download_progress(self, download_id: str):
        return self._progress_tracker.get_download_progress(download_id)

    def close(self) -> None:
        self._executor.shutdown(wait=False)
