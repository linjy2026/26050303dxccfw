import asyncio
import hashlib
import os
from typing import Optional, List, Dict, Any, Callable, AsyncIterator
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, BucketStore, ObjectMetadata
from object_store.multipart import MultipartUploadManager, UploadResult
from object_store.utils.checksum import compute_md5, verify_file_integrity
from object_store.utils.progress import ProgressTracker, DownloadStatus as ProgressDownloadStatus
from object_store.utils.memory_map import MemoryMappedReader, MemoryMappedWriter
from object_store.utils.helpers import generate_id


@dataclass
class PutResult:
    success: bool
    bucket: str
    key: str
    size: int
    etag: str
    md5: str
    upload_id: Optional[str] = None
    error: Optional[str] = None


@dataclass
class GetResult:
    success: bool
    bucket: str
    key: str
    data: Optional[bytes]
    metadata: Optional[ObjectMetadata]
    error: Optional[str] = None


@dataclass
class HeadResult:
    exists: bool
    bucket: str
    key: str
    metadata: Optional[ObjectMetadata] = None


class ObjectService:
    def __init__(
        self,
        config: Config,
        block_store: BlockStore,
        meta_store: MetaStore,
        bucket_store: BucketStore,
        upload_manager: MultipartUploadManager,
        progress_tracker: ProgressTracker
    ):
        self._config = config
        self._block_store = block_store
        self._meta_store = meta_store
        self._bucket_store = bucket_store
        self._upload_manager = upload_manager
        self._progress_tracker = progress_tracker
        self._executor = ThreadPoolExecutor(max_workers=16)

    async def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> PutResult:
        result = await self._upload_manager.upload_single_part(
            bucket=bucket,
            key=key,
            data=data,
            content_type=content_type,
            metadata=metadata
        )
        return PutResult(
            success=result.success,
            bucket=result.bucket,
            key=result.key,
            size=result.size,
            etag=result.etag,
            md5=result.md5,
            upload_id=result.upload_id,
            error=result.error
        )

    async def put_large_file(
        self,
        bucket: str,
        key: str,
        file_path: str,
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
        use_mmap: bool = True
    ) -> PutResult:
        if not os.path.exists(file_path):
            return PutResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error='File not found'
            )
        file_size = os.path.getsize(file_path)
        if file_size == 0:
            return PutResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error='Empty file'
            )
        if file_size <= self._config.block_size:
            if use_mmap:
                with MemoryMappedReader(file_path) as reader:
                    data = reader.read()
            else:
                with open(file_path, 'rb') as f:
                    data = f.read()
            return await self.put_object(bucket, key, data, content_type, metadata)
        block_size = self._config.block_size
        total_parts = (file_size + block_size - 1) // block_size
        if total_parts > self._config.max_parts:
            return PutResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error=f'File too large: requires {total_parts} parts, max is {self._config.max_parts}'
            )
        upload_id = await self._upload_manager.initiate_upload(
            bucket=bucket,
            key=key,
            total_size=file_size,
            total_parts=total_parts,
            metadata=metadata
        )
        if upload_id is None:
            return PutResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error='Failed to initiate upload'
            )
        try:
            loop = asyncio.get_event_loop()
            if use_mmap:
                async def upload_part_mmap(part_num: int, offset: int, size: int):
                    def read_and_upload():
                        with MemoryMappedReader(file_path, offset=offset, length=size) as reader:
                            chunk = reader.read()
                        return chunk
                    chunk = await loop.run_in_executor(self._executor, read_and_upload)
                    if chunk:
                        await self._upload_manager.upload_part(upload_id, part_num, chunk)
            else:
                async def upload_part_direct(part_num: int, offset: int, size: int):
                    def read_and_upload():
                        with open(file_path, 'rb') as f:
                            f.seek(offset)
                            chunk = f.read(size)
                        return chunk
                    chunk = await loop.run_in_executor(self._executor, read_and_upload)
                    if chunk:
                        await self._upload_manager.upload_part(upload_id, part_num, chunk)
            upload_func = upload_part_mmap if use_mmap else upload_part_direct
            tasks = []
            for part_num in range(1, total_parts + 1):
                offset = (part_num - 1) * block_size
                remaining = file_size - offset
                chunk_size = min(block_size, remaining)
                tasks.append(upload_func(part_num, offset, chunk_size))
            await asyncio.gather(*tasks)
            result = await self._upload_manager.complete_upload(upload_id)
            if result.success:
                return PutResult(
                    success=True,
                    bucket=result.bucket,
                    key=result.key,
                    size=result.size,
                    etag=result.etag,
                    md5=result.md5,
                    upload_id=upload_id
                )
            else:
                await self._upload_manager.abort_upload(upload_id)
                return PutResult(
                    success=False,
                    bucket=bucket,
                    key=key,
                    size=0,
                    etag='',
                    md5='',
                    error=result.error or 'Upload failed'
                )
        except Exception as e:
            await self._upload_manager.abort_upload(upload_id)
            return PutResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error=str(e)
            )

    async def get_object(
        self,
        bucket: str,
        key: str,
        range_start: Optional[int] = None,
        range_end: Optional[int] = None
    ) -> GetResult:
        metadata = self._meta_store.get_object(bucket, key)
        if metadata is None:
            return GetResult(
                success=False,
                bucket=bucket,
                key=key,
                data=None,
                metadata=None,
                error='Object not found'
            )
        if range_start is None:
            range_start = 0
        if range_end is None or range_end >= metadata.size:
            range_end = metadata.size - 1
        if range_start > range_end:
            return GetResult(
                success=False,
                bucket=bucket,
                key=key,
                data=None,
                metadata=metadata,
                error='Invalid range'
            )
        loop = asyncio.get_event_loop()
        def assemble_data():
            blocks = []
            for block_info in metadata.block_index:
                block_offset = block_info['offset']
                block_size = block_info['size']
                block_end = block_offset + block_size - 1
                if block_end < range_start:
                    continue
                if block_offset > range_end:
                    break
                read_start = max(0, range_start - block_offset)
                read_end = min(block_size - 1, range_end - block_offset)
                block_data = self._block_store.get_block(block_info['hash'])
                if block_data is None:
                    return None
                chunk = block_data[read_start:read_end + 1]
                blocks.append(chunk)
            return b''.join(blocks)
        data = await loop.run_in_executor(self._executor, assemble_data)
        if data is None:
            return GetResult(
                success=False,
                bucket=bucket,
                key=key,
                data=None,
                metadata=metadata,
                error='Failed to retrieve data blocks'
            )
        return GetResult(
            success=True,
            bucket=bucket,
            key=key,
            data=data,
            metadata=metadata
        )

    async def get_object_stream(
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
            status=ProgressDownloadStatus.DOWNLOADING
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
                        status=ProgressDownloadStatus.FAILED,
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
                status=ProgressDownloadStatus.COMPLETED
            )
        except Exception as e:
            self._progress_tracker.update_download_progress(
                download_id=download_id,
                status=ProgressDownloadStatus.FAILED,
                error_message=str(e)
            )
            raise

    def head_object(self, bucket: str, key: str) -> HeadResult:
        metadata = self._meta_store.get_object(bucket, key)
        if metadata is None:
            return HeadResult(exists=False, bucket=bucket, key=key)
        return HeadResult(exists=True, bucket=bucket, key=key, metadata=metadata)

    def delete_object(self, bucket: str, key: str) -> bool:
        obj = self._meta_store.delete_object(bucket, key)
        return obj is not None

    def list_objects(self, bucket: str, prefix: str = '', limit: int = 1000) -> List[ObjectMetadata]:
        return self._meta_store.list_objects(bucket, prefix, limit)

    def get_upload_progress(self, upload_id: str):
        return self._progress_tracker.get_upload_progress(upload_id)

    def get_download_progress(self, download_id: str):
        return self._progress_tracker.get_download_progress(download_id)

    def close(self) -> None:
        self._executor.shutdown(wait=False)
