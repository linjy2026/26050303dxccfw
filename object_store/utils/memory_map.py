import os
import mmap
from typing import BinaryIO, Optional, Iterator, Tuple


class MemoryMappedReader:
    def __init__(self, file_path: str, offset: int = 0, length: Optional[int] = None):
        self._file_path = file_path
        self._offset = offset
        self._length = length
        self._file: Optional[BinaryIO] = None
        self._mmap: Optional[mmap.mmap] = None
        self._pos = 0
        self._total_size = 0

    def __enter__(self) -> 'MemoryMappedReader':
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def open(self) -> None:
        if self._mmap is not None:
            return
        self._file = open(self._file_path, 'rb')
        file_size = os.path.getsize(self._file_path)
        if self._offset > file_size:
            self._total_size = 0
            self._mmap = None
            return
        if self._length is None:
            self._length = file_size - self._offset
        else:
            self._length = min(self._length, file_size - self._offset)
        self._total_size = self._length
        access = mmap.ACCESS_READ
        self._mmap = mmap.mmap(
            self._file.fileno(),
            length=self._length,
            offset=self._offset,
            access=access
        )
        self._pos = 0

    def close(self) -> None:
        if self._mmap is not None:
            try:
                self._mmap.close()
            except Exception:
                pass
            self._mmap = None
        if self._file is not None:
            try:
                self._file.close()
            except Exception:
                pass
            self._file = None

    @property
    def size(self) -> int:
        return self._total_size

    def read(self, size: int = -1) -> bytes:
        if self._mmap is None:
            return b''
        if size < 0 or size is None:
            result = self._mmap[self._pos:]
            self._pos = self._total_size
            return result
        end_pos = min(self._pos + size, self._total_size)
        result = self._mmap[self._pos:end_pos]
        self._pos = end_pos
        return result

    def readinto(self, buffer: bytearray) -> int:
        if self._mmap is None:
            return 0
        available = self._total_size - self._pos
        if available <= 0:
            return 0
        read_size = min(len(buffer), available)
        buffer[:read_size] = self._mmap[self._pos:self._pos + read_size]
        self._pos += read_size
        return read_size

    def seek(self, offset: int, whence: int = 0) -> int:
        if whence == 0:
            self._pos = offset
        elif whence == 1:
            self._pos += offset
        elif whence == 2:
            self._pos = self._total_size + offset
        self._pos = max(0, min(self._pos, self._total_size))
        return self._pos

    def tell(self) -> int:
        return self._pos

    def __iter__(self) -> Iterator[bytes]:
        return self

    def __next__(self) -> bytes:
        line = self.readline()
        if not line:
            raise StopIteration
        return line

    def readline(self, size: int = -1) -> bytes:
        if self._mmap is None:
            return b''
        start = self._pos
        while self._pos < self._total_size:
            if self._mmap[self._pos] == ord(b'\n'):
                self._pos += 1
                return self._mmap[start:self._pos]
            self._pos += 1
            if 0 <= size <= self._pos - start:
                return self._mmap[start:self._pos]
        return self._mmap[start:self._pos]

    def get_slice(self, start: int, end: int) -> memoryview:
        if self._mmap is None:
            raise ValueError("Memory map not initialized")
        start = max(0, start)
        end = min(end, self._total_size)
        return memoryview(self._mmap)[start:end]


class MemoryMappedWriter:
    def __init__(self, file_path: str, expected_size: int):
        self._file_path = file_path
        self._expected_size = expected_size
        self._file: Optional[BinaryIO] = None
        self._mmap: Optional[mmap.mmap] = None
        self._pos = 0
        self._actual_size = 0

    def __enter__(self) -> 'MemoryMappedWriter':
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def open(self) -> None:
        if self._mmap is not None:
            return
        os.makedirs(os.path.dirname(self._file_path), exist_ok=True)
        initial_size = max(self._expected_size, 4096)
        with open(self._file_path, 'wb') as f:
            f.seek(initial_size - 1)
            f.write(b'\0')
        self._file = open(self._file_path, 'r+b')
        self._mmap = mmap.mmap(
            self._file.fileno(),
            length=initial_size,
            access=mmap.ACCESS_WRITE
        )
        self._pos = 0
        self._actual_size = 0

    def close(self) -> None:
        if self._mmap is not None:
            try:
                self._mmap.flush()
                self._mmap.close()
            except Exception:
                pass
            self._mmap = None
        if self._file is not None:
            try:
                self._file.flush()
                self._file.close()
            except Exception:
                pass
            self._file = None
        if os.path.exists(self._file_path):
            with open(self._file_path, 'r+b') as f:
                f.truncate(self._actual_size)

    @property
    def written_size(self) -> int:
        return self._actual_size

    def write(self, data: bytes) -> int:
        if self._mmap is None:
            raise ValueError("Memory map not initialized")
        data_len = len(data)
        required = self._pos + data_len
        current_mmap_size = self._mmap.size() if self._mmap else 0
        if required > current_mmap_size:
            self._resize_mmap(max(required * 2, current_mmap_size * 2))
        self._mmap[self._pos:self._pos + data_len] = data
        self._pos += data_len
        self._actual_size = max(self._actual_size, self._pos)
        return data_len

    def _resize_mmap(self, new_size: int) -> None:
        if self._mmap is not None:
            self._mmap.flush()
            self._mmap.close()
            self._mmap = None
        if self._file is not None:
            self._file.flush()
            self._file.close()
            self._file = None
        with open(self._file_path, 'r+b') as f:
            f.seek(new_size - 1)
            f.write(b'\0')
            f.flush()
        self._file = open(self._file_path, 'r+b')
        self._mmap = mmap.mmap(
            self._file.fileno(),
            length=new_size,
            access=mmap.ACCESS_WRITE
        )

    def seek(self, offset: int, whence: int = 0) -> int:
        if whence == 0:
            self._pos = offset
        elif whence == 1:
            self._pos += offset
        elif whence == 2:
            self._pos = self._actual_size + offset
        self._pos = max(0, self._pos)
        return self._pos

    def tell(self) -> int:
        return self._pos

    def flush(self) -> None:
        if self._mmap is not None:
            self._mmap.flush()
        if self._file is not None:
            self._file.flush()
