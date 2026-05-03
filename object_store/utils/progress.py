import time
import threading
from dataclasses import dataclass, field
from typing import Optional, Dict, Callable
from enum import Enum


class UploadStatus(Enum):
    INITIATED = "initiated"
    UPLOADING = "uploading"
    PAUSED = "paused"
    COMPLETED = "completed"
    ABORTED = "aborted"
    FAILED = "failed"


class DownloadStatus(Enum):
    INITIATED = "initiated"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    ABORTED = "aborted"
    FAILED = "failed"


@dataclass
class UploadProgress:
    upload_id: str
    bucket: str
    key: str
    total_size: int
    uploaded_size: int = 0
    total_parts: int = 0
    completed_parts: int = 0
    status: UploadStatus = UploadStatus.INITIATED
    start_time: float = field(default_factory=time.time)
    update_time: float = field(default_factory=time.time)
    error_message: Optional[str] = None
    etag: Optional[str] = None
    completed_parts_info: Dict[int, Dict] = field(default_factory=dict)

    def percentage(self) -> float:
        if self.total_size == 0:
            return 100.0 if self.status == UploadStatus.COMPLETED else 0.0
        return (self.uploaded_size / self.total_size) * 100

    def speed_bytes_per_second(self) -> float:
        elapsed = time.time() - self.start_time
        if elapsed <= 0:
            return 0.0
        return self.uploaded_size / elapsed

    def estimated_remaining_seconds(self) -> Optional[float]:
        speed = self.speed_bytes_per_second()
        if speed <= 0:
            return None
        remaining = self.total_size - self.uploaded_size
        if remaining <= 0:
            return 0.0
        return remaining / speed


@dataclass
class DownloadProgress:
    download_id: str
    bucket: str
    key: str
    total_size: int
    downloaded_size: int = 0
    status: DownloadStatus = DownloadStatus.INITIATED
    start_time: float = field(default_factory=time.time)
    update_time: float = field(default_factory=time.time)
    error_message: Optional[str] = None

    def percentage(self) -> float:
        if self.total_size == 0:
            return 100.0 if self.status == DownloadStatus.COMPLETED else 0.0
        return (self.downloaded_size / self.total_size) * 100

    def speed_bytes_per_second(self) -> float:
        elapsed = time.time() - self.start_time
        if elapsed <= 0:
            return 0.0
        return self.downloaded_size / elapsed

    def estimated_remaining_seconds(self) -> Optional[float]:
        speed = self.speed_bytes_per_second()
        if speed <= 0:
            return None
        remaining = self.total_size - self.downloaded_size
        if remaining <= 0:
            return 0.0
        return remaining / speed


class ProgressTracker:
    def __init__(self):
        self._lock = threading.RLock()
        self._upload_progress: Dict[str, UploadProgress] = {}
        self._download_progress: Dict[str, DownloadProgress] = {}
        self._on_upload_update: Optional[Callable[[UploadProgress], None]] = None
        self._on_download_update: Optional[Callable[[DownloadProgress], None]] = None

    def register_upload_callback(self, callback: Callable[[UploadProgress], None]) -> None:
        self._on_upload_update = callback

    def register_download_callback(self, callback: Callable[[DownloadProgress], None]) -> None:
        self._on_download_update = callback

    def create_upload_progress(
        self,
        upload_id: str,
        bucket: str,
        key: str,
        total_size: int,
        total_parts: int = 0
    ) -> UploadProgress:
        with self._lock:
            progress = UploadProgress(
                upload_id=upload_id,
                bucket=bucket,
                key=key,
                total_size=total_size,
                total_parts=total_parts
            )
            self._upload_progress[upload_id] = progress
            return progress

    def update_upload_progress(
        self,
        upload_id: str,
        uploaded_size: Optional[int] = None,
        completed_parts: Optional[int] = None,
        status: Optional[UploadStatus] = None,
        error_message: Optional[str] = None,
        etag: Optional[str] = None,
        part_info: Optional[Dict[int, Dict]] = None
    ) -> Optional[UploadProgress]:
        with self._lock:
            if upload_id not in self._upload_progress:
                return None
            progress = self._upload_progress[upload_id]
            progress.update_time = time.time()
            if uploaded_size is not None:
                progress.uploaded_size = uploaded_size
            if completed_parts is not None:
                progress.completed_parts = completed_parts
            if status is not None:
                progress.status = status
            if error_message is not None:
                progress.error_message = error_message
            if etag is not None:
                progress.etag = etag
            if part_info is not None:
                progress.completed_parts_info.update(part_info)
            if self._on_upload_update:
                self._on_upload_update(progress)
            return progress

    def get_upload_progress(self, upload_id: str) -> Optional[UploadProgress]:
        with self._lock:
            return self._upload_progress.get(upload_id)

    def remove_upload_progress(self, upload_id: str) -> None:
        with self._lock:
            self._upload_progress.pop(upload_id, None)

    def create_download_progress(
        self,
        download_id: str,
        bucket: str,
        key: str,
        total_size: int
    ) -> DownloadProgress:
        with self._lock:
            progress = DownloadProgress(
                download_id=download_id,
                bucket=bucket,
                key=key,
                total_size=total_size
            )
            self._download_progress[download_id] = progress
            return progress

    def update_download_progress(
        self,
        download_id: str,
        downloaded_size: Optional[int] = None,
        status: Optional[DownloadStatus] = None,
        error_message: Optional[str] = None
    ) -> Optional[DownloadProgress]:
        with self._lock:
            if download_id not in self._download_progress:
                return None
            progress = self._download_progress[download_id]
            progress.update_time = time.time()
            if downloaded_size is not None:
                progress.downloaded_size = downloaded_size
            if status is not None:
                progress.status = status
            if error_message is not None:
                progress.error_message = error_message
            if self._on_download_update:
                self._on_download_update(progress)
            return progress

    def get_download_progress(self, download_id: str) -> Optional[DownloadProgress]:
        with self._lock:
            return self._download_progress.get(download_id)

    def remove_download_progress(self, download_id: str) -> None:
        with self._lock:
            self._download_progress.pop(download_id, None)

    def get_all_active_uploads(self) -> Dict[str, UploadProgress]:
        with self._lock:
            return {
                uid: up for uid, up in self._upload_progress.items()
                if up.status in (UploadStatus.INITIATED, UploadStatus.UPLOADING, UploadStatus.PAUSED)
            }

    def get_all_active_downloads(self) -> Dict[str, DownloadProgress]:
        with self._lock:
            return {
                did: dp for did, dp in self._download_progress.items()
                if dp.status in (DownloadStatus.INITIATED, DownloadStatus.DOWNLOADING)
            }
