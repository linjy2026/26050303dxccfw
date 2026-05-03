import asyncio
import hashlib
import time
import io
from typing import Optional, List, Dict, Any, BinaryIO
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, BucketStore, UploadSession, PartInfo, UploadStatus
from object_store.utils.checksum import compute_md5
from object_store.utils.helpers import generate_upload_id
from object_store.utils.progress import ProgressTracker, UploadStatus as ProgressUploadStatus


@dataclass
class UploadResult:
    success: bool
    bucket: str
    key: str
    size: int
    etag: str
    md5: str
    error: Optional[str] = None
    upload_id: Optional[str] = None


class MultipartUploadManager:
    def __init__(
        self,
        config: Config,
        block_store: BlockStore,
        meta_store: MetaStore,
        bucket_store: BucketStore,
        progress_tracker: ProgressTracker
    ):
        self._config = config
        self._block_store = block_store
        self._meta_store = meta_store
        self._bucket_store = bucket_store
        self._progress_tracker = progress_tracker
        self._executor = ThreadPoolExecutor(max_workers=8)

    @property
    def max_parts(self) -> int:
        return self._config.max_parts

    @property
    def block_size(self) -> int:
        return self._config.block_size

    async def initiate_upload(
        self,
        bucket: str,
        key: str,
        total_size: Optional[int] = None,
        total_parts: Optional[int] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> Optional[str]:
        if not self._bucket_store.bucket_exists(bucket):
            return None
        if total_parts is not None and total_parts > self._config.max_parts:
            return None
        upload_id = generate_upload_id()
        if total_size is not None and total_parts is None:
            total_parts = (total_size + self._config.block_size - 1) // self._config.block_size
            total_parts = min(total_parts, self._config.max_parts)
        session = self._meta_store.create_upload_session(
            upload_id=upload_id,
            bucket=bucket,
            key=key,
            block_size=self._config.block_size,
            total_size=total_size,
            total_parts=total_parts,
            metadata=metadata
        )
        if total_size is None:
            total_size = 0
        self._progress_tracker.create_upload_progress(
            upload_id=upload_id,
            bucket=bucket,
            key=key,
            total_size=total_size,
            total_parts=total_parts or 0
        )
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            status=ProgressUploadStatus.UPLOADING
        )
        return upload_id

    async def upload_part(
        self,
        upload_id: str,
        part_number: int,
        data: bytes,
        expected_md5: Optional[str] = None
    ) -> Optional[PartInfo]:
        if part_number < 1 or part_number > self._config.max_parts:
            return None
        if len(data) > self._config.block_size:
            return None
        session = self._meta_store.get_upload_session(upload_id)
        if session is None:
            return None
        if session.status not in (UploadStatus.INITIATED, UploadStatus.UPLOADING):
            return None
        actual_md5 = compute_md5(data)
        if expected_md5 is not None and expected_md5 != actual_md5:
            return None
        loop = asyncio.get_event_loop()
        block_hash = await loop.run_in_executor(
            self._executor, self._block_store.store_block, data
        )
        etag = actual_md5
        part_info = PartInfo(
            part_number=part_number,
            block_hash=block_hash,
            size=len(data),
            md5=actual_md5,
            etag=etag
        )
        session.parts[part_number] = part_info
        session.status = UploadStatus.UPLOADING
        self._meta_store.update_upload_session(session)
        uploaded_size = sum(p.size for p in session.parts.values())
        completed_parts = len(session.parts)
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            uploaded_size=uploaded_size,
            completed_parts=completed_parts,
            status=ProgressUploadStatus.UPLOADING,
            part_info={part_number: part_info.to_dict()}
        )
        return part_info

    async def complete_upload(
        self,
        upload_id: str,
        parts: Optional[List[Dict[str, Any]]] = None
    ) -> Optional[UploadResult]:
        session = self._meta_store.get_upload_session(upload_id)
        if session is None:
            return None
        if session.status not in (UploadStatus.INITIATED, UploadStatus.UPLOADING):
            return None
        if not session.parts:
            return UploadResult(
                success=False,
                bucket=session.bucket,
                key=session.key,
                size=0,
                etag='',
                md5='',
                error='No parts uploaded',
                upload_id=upload_id
            )
        sorted_parts = sorted(session.parts.values(), key=lambda p: p.part_number)
        expected_part_number = 1
        block_index = []
        total_size = 0
        etag_parts = []
        content_md5 = hashlib.md5()
        for part in sorted_parts:
            if part.part_number != expected_part_number:
                return UploadResult(
                    success=False,
                    bucket=session.bucket,
                    key=session.key,
                    size=0,
                    etag='',
                    md5='',
                    error=f'Missing part {expected_part_number}',
                    upload_id=upload_id
                )
            expected_part_number += 1
            block_data = self._block_store.get_block(part.block_hash)
            if block_data is None:
                return UploadResult(
                    success=False,
                    bucket=session.bucket,
                    key=session.key,
                    size=0,
                    etag='',
                    md5='',
                    error=f'Part {part.part_number} data missing',
                    upload_id=upload_id
                )
            content_md5.update(block_data)
            block_index.append({
                'hash': part.block_hash,
                'offset': total_size,
                'size': part.size,
                'part_number': part.part_number
            })
            total_size += part.size
            etag_parts.append(part.etag)
        final_md5 = content_md5.hexdigest()
        etag = hashlib.md5(''.join(etag_parts).encode()).hexdigest() + f'-{len(sorted_parts)}'
        content_type = session.metadata.get('Content-Type')
        self._meta_store.put_object(
            bucket=session.bucket,
            key=session.key,
            size=total_size,
            md5=final_md5,
            etag=etag,
            block_index=block_index,
            content_type=content_type,
            metadata=session.metadata
        )
        session.status = UploadStatus.COMPLETED
        self._meta_store.update_upload_session(session)
        self._meta_store.delete_upload_session(upload_id)
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            uploaded_size=total_size,
            completed_parts=len(sorted_parts),
            status=ProgressUploadStatus.COMPLETED,
            etag=etag
        )
        return UploadResult(
            success=True,
            bucket=session.bucket,
            key=session.key,
            size=total_size,
            etag=etag,
            md5=final_md5,
            upload_id=upload_id
        )

    async def abort_upload(self, upload_id: str) -> bool:
        session = self._meta_store.get_upload_session(upload_id)
        if session is None:
            return False
        if session.status == UploadStatus.COMPLETED:
            return False
        session.status = UploadStatus.ABORTED
        self._meta_store.update_upload_session(session)
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            status=ProgressUploadStatus.ABORTED
        )
        return True

    def get_upload_session(self, upload_id: str) -> Optional[UploadSession]:
        return self._meta_store.get_upload_session(upload_id)

    def get_uploaded_parts(self, upload_id: str) -> List[PartInfo]:
        session = self._meta_store.get_upload_session(upload_id)
        if session is None:
            return []
        return sorted(session.parts.values(), key=lambda p: p.part_number)

    async def upload_single_part(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> UploadResult:
        if not self._bucket_store.bucket_exists(bucket):
            return UploadResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error='Bucket does not exist'
            )
        if len(data) == 0:
            return UploadResult(
                success=False,
                bucket=bucket,
                key=key,
                size=0,
                etag='',
                md5='',
                error='Empty data'
            )
        upload_id = generate_upload_id()
        self._progress_tracker.create_upload_progress(
            upload_id=upload_id,
            bucket=bucket,
            key=key,
            total_size=len(data),
            total_parts=1
        )
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            status=ProgressUploadStatus.UPLOADING
        )
        md5_hash = compute_md5(data)
        loop = asyncio.get_event_loop()
        block_hash = await loop.run_in_executor(
            self._executor, self._block_store.store_block, data
        )
        block_index = [{
            'hash': block_hash,
            'offset': 0,
            'size': len(data),
            'part_number': 1
        }]
        etag = md5_hash
        self._meta_store.put_object(
            bucket=bucket,
            key=key,
            size=len(data),
            md5=md5_hash,
            etag=etag,
            block_index=block_index,
            content_type=content_type,
            metadata=metadata or {}
        )
        self._progress_tracker.update_upload_progress(
            upload_id=upload_id,
            uploaded_size=len(data),
            completed_parts=1,
            status=ProgressUploadStatus.COMPLETED,
            etag=etag
        )
        return UploadResult(
            success=True,
            bucket=bucket,
            key=key,
            size=len(data),
            etag=etag,
            md5=md5_hash,
            upload_id=upload_id
        )

    def close(self) -> None:
        self._executor.shutdown(wait=False)
