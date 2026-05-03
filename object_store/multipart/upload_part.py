from dataclasses import dataclass
from typing import Optional


@dataclass
class MultipartPart:
    part_number: int
    etag: str
    size: int
    block_hash: Optional[str] = None
    md5: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            'part_number': self.part_number,
            'etag': self.etag,
            'size': self.size,
            'block_hash': self.block_hash,
            'md5': self.md5
        }

    @classmethod
    def from_dict(cls, data: dict) -> 'MultipartPart':
        return cls(
            part_number=data['part_number'],
            etag=data['etag'],
            size=data['size'],
            block_hash=data.get('block_hash'),
            md5=data.get('md5')
        )
