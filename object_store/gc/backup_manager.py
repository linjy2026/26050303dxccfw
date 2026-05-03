import asyncio
import os
import shutil
import time
from dataclasses import dataclass
from typing import Optional, List
import threading
from datetime import datetime


@dataclass
class BackupStats:
    backup_id: str
    created_at: float
    size_bytes: int
    is_valid: bool


class BackupManager:
    def __init__(
        self,
        config,
        meta_store=None
    ):
        self._config = config
        self._meta_store = meta_store
        self._base_path = config.base_path
        self._backup_path = os.path.join(self._base_path, 'backups')
        self._db_path = config.metadata_db_path
        self._max_backups = config.max_backup_count
        self._interval = config.backup_interval_seconds
        self._running = False
        self._backup_task: Optional[asyncio.Task] = None
        self._lock = threading.Lock()
        self._last_backup: Optional[BackupStats] = None
        os.makedirs(self._backup_path, exist_ok=True)

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._backup_task = asyncio.create_task(self._backup_loop())

    async def stop(self) -> None:
        self._running = False
        if self._backup_task is not None:
            self._backup_task.cancel()
            try:
                await self._backup_task
            except asyncio.CancelledError:
                pass

    async def _backup_loop(self) -> None:
        while self._running:
            try:
                await self.create_backup()
            except Exception:
                pass
            for _ in range(self._interval):
                if not self._running:
                    break
                await asyncio.sleep(1)

    async def create_backup(self) -> Optional[BackupStats]:
        with self._lock:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            backup_id = f'backup_{timestamp}'
            backup_dir = os.path.join(self._backup_path, backup_id)

            try:
                os.makedirs(backup_dir, exist_ok=True)

                db_backup_path = os.path.join(backup_dir, 'metadata.db')
                if os.path.exists(self._db_path):
                    shutil.copy2(self._db_path, db_backup_path)

                self._write_manifest(backup_dir, backup_id)

                total_size = self._calculate_backup_size(backup_dir)

                stats = BackupStats(
                    backup_id=backup_id,
                    created_at=time.time(),
                    size_bytes=total_size,
                    is_valid=True
                )
                self._last_backup = stats

                self._rotate_backups()

                return stats

            except Exception:
                if os.path.exists(backup_dir):
                    shutil.rmtree(backup_dir, ignore_errors=True)
                return None

    def _write_manifest(self, backup_dir: str, backup_id: str) -> None:
        import json
        manifest = {
            'backup_id': backup_id,
            'created_at': time.time(),
            'created_at_iso': datetime.now().isoformat(),
            'version': '1.0'
        }
        manifest_path = os.path.join(backup_dir, 'manifest.json')
        with open(manifest_path, 'w') as f:
            json.dump(manifest, f, indent=2)

    def _calculate_backup_size(self, backup_dir: str) -> int:
        total_size = 0
        if os.path.exists(backup_dir):
            for dirpath, dirnames, filenames in os.walk(backup_dir):
                for filename in filenames:
                    filepath = os.path.join(dirpath, filename)
                    total_size += os.path.getsize(filepath)
        return total_size

    def _rotate_backups(self) -> None:
        backups = self.list_backups()
        if len(backups) > self._max_backups:
            backups_sorted = sorted(backups, key=lambda x: x.created_at)
            for old_backup in backups_sorted[:-self._max_backups]:
                backup_dir = os.path.join(self._backup_path, old_backup.backup_id)
                if os.path.exists(backup_dir):
                    shutil.rmtree(backup_dir, ignore_errors=True)

    def list_backups(self) -> List[BackupStats]:
        backups = []
        if not os.path.exists(self._backup_path):
            return backups

        for backup_id in os.listdir(self._backup_path):
            backup_dir = os.path.join(self._backup_path, backup_id)
            if not os.path.isdir(backup_dir):
                continue

            manifest_path = os.path.join(backup_dir, 'manifest.json')
            if os.path.exists(manifest_path):
                import json
                try:
                    with open(manifest_path, 'r') as f:
                        manifest = json.load(f)
                    total_size = self._calculate_backup_size(backup_dir)
                    backups.append(BackupStats(
                        backup_id=manifest.get('backup_id', backup_id),
                        created_at=manifest.get('created_at', 0),
                        size_bytes=total_size,
                        is_valid=True
                    ))
                except Exception:
                    pass

        return sorted(backups, key=lambda x: x.created_at, reverse=True)

    def restore_backup(self, backup_id: str) -> bool:
        backup_dir = os.path.join(self._backup_path, backup_id)
        if not os.path.exists(backup_dir):
            return False

        db_backup_path = os.path.join(backup_dir, 'metadata.db')
        if not os.path.exists(db_backup_path):
            return False

        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            pre_restore_backup = os.path.join(
                self._backup_path, f'pre_restore_{timestamp}.db'
            )
            if os.path.exists(self._db_path):
                shutil.copy2(self._db_path, pre_restore_backup)

            shutil.copy2(db_backup_path, self._db_path)

            return True

        except Exception:
            return False

    def get_last_backup(self) -> Optional[BackupStats]:
        return self._last_backup

    def is_running(self) -> bool:
        return self._running
