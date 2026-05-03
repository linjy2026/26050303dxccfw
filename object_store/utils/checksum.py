import hashlib
from typing import BinaryIO, Optional


def compute_md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def compute_md5_stream(stream: BinaryIO, chunk_size: int = 8192) -> str:
    md5 = hashlib.md5()
    while True:
        chunk = stream.read(chunk_size)
        if not chunk:
            break
        md5.update(chunk)
    return md5.hexdigest()


def compute_md5_file(file_path: str, chunk_size: int = 8192) -> str:
    md5 = hashlib.md5()
    with open(file_path, 'rb') as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            md5.update(chunk)
    return md5.hexdigest()


def verify_integrity(data: bytes, expected_md5: str) -> bool:
    return compute_md5(data) == expected_md5


def verify_file_integrity(file_path: str, expected_md5: str) -> bool:
    return compute_md5_file(file_path) == expected_md5
