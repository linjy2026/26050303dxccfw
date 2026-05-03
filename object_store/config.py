import os
import uuid
from dataclasses import dataclass, field
from typing import Optional
import shutil


@dataclass
class Config:
    base_path: str = field(default_factory=lambda: os.path.join(os.getcwd(), "storage"))
    metadata_db_path: Optional[str] = None
    block_size: int = 8 * 1024 * 1024  # 8MB per block
    max_parts: int = 10000
    gc_interval_seconds: int = 300  # 5 minutes
    orphan_block_ttl_seconds: int = 86400  # 24 hours
    upload_session_ttl_seconds: int = 86400  # 24 hours
    max_upload_size: int = 10 * 1024 * 1024 * 1024  # 10GB
    max_concurrent_connections: int = 1000
    host: str = "127.0.0.1"
    port: int = 8080
    instance_id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    
    min_free_disk_space: int = 100 * 1024 * 1024  # 100MB minimum free space
    lock_timeout_seconds: int = 30  # Lock acquisition timeout
    enable_immediate_delete: bool = False  # Immediately delete blocks on object deletion
    md5_chunk_size: int = 64 * 1024  # 64KB chunks for streaming MD5
    
    enable_versioning: bool = False  # Enable object versioning
    max_versions_per_object: int = 100  # Maximum versions per object
    
    backup_interval_seconds: int = 3600  # 1 hour backup interval
    max_backup_count: int = 24  # Keep last 24 backups
    
    scrubber_interval_seconds: int = 21600  # 6 hours scrub interval
    enable_scrubber: bool = False  # Enable data scrubber
    scrubber_batch_size: int = 100  # Scrubber batch size
    
    connection_pool_size: int = 10  # SQLite connection pool size

    def __post_init__(self):
        if not os.path.isabs(self.base_path):
            self.base_path = os.path.abspath(self.base_path)
        if self.metadata_db_path is None:
            self.metadata_db_path = os.path.join(self.base_path, "metadata.db")
        elif not os.path.isabs(self.metadata_db_path):
            self.metadata_db_path = os.path.abspath(self.metadata_db_path)

    @property
    def blocks_path(self) -> str:
        return os.path.join(self.base_path, "blocks")

    @property
    def buckets_path(self) -> str:
        return os.path.join(self.base_path, "buckets")

    @property
    def temp_path(self) -> str:
        return os.path.join(self.base_path, "temp")

    @property
    def upload_sessions_path(self) -> str:
        return os.path.join(self.base_path, "upload_sessions")

    def create_directories(self) -> None:
        for path in [
            self.base_path,
            self.blocks_path,
            self.buckets_path,
            self.temp_path,
            self.upload_sessions_path
        ]:
            os.makedirs(path, exist_ok=True)

    def get_free_disk_space(self) -> int:
        try:
            usage = shutil.disk_usage(self.base_path)
            return usage.free
        except Exception:
            return 0

    def check_disk_space(self, required_bytes: int = 0) -> bool:
        free = self.get_free_disk_space()
        required = required_bytes + self.min_free_disk_space
        return free >= required
