import os
import uuid
from dataclasses import dataclass, field
from typing import Optional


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
