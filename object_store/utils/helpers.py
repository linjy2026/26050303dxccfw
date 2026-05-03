import os
import uuid
import hashlib
from typing import Optional


def generate_id() -> str:
    return str(uuid.uuid4()).replace('-', '')


def generate_upload_id() -> str:
    return 'upload-' + str(uuid.uuid4()).replace('-', '')


def compute_block_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def path_safe_join(base_path: str, *paths: str) -> Optional[str]:
    result = os.path.join(base_path, *paths)
    result = os.path.normpath(result)
    base_path = os.path.normpath(base_path)
    if not result.startswith(base_path + os.sep) and result != base_path:
        return None
    return result


def get_file_size(file_path: str) -> int:
    return os.path.getsize(file_path)


def is_valid_bucket_name(name: str) -> bool:
    if not name or len(name) > 63:
        return False
    if not name[0].isalnum() or not name[-1].isalnum():
        return False
    for ch in name:
        if not (ch.isalnum() or ch in '-._'):
            return False
    if '--' in name:
        return False
    return True


def is_valid_object_key(key: str) -> bool:
    if not key or len(key) > 1024:
        return False
    if '..' in key:
        return False
    return True
