import json
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, asdict


@dataclass
class APIResponse:
    success: bool
    data: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    status_code: int = 200

    def to_dict(self) -> Dict[str, Any]:
        result = {'success': self.success}
        if self.data is not None:
            result['data'] = self.data
        if self.error is not None:
            result['error'] = self.error
        return result

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


def success_response(data: Dict[str, Any], status_code: int = 200) -> APIResponse:
    return APIResponse(success=True, data=data, status_code=status_code)


def error_response(message: str, status_code: int = 400) -> APIResponse:
    return APIResponse(success=False, error=message, status_code=status_code)


def parse_range_header(range_header: Optional[str], total_size: int) -> Optional[tuple]:
    if range_header is None:
        return None
    if not range_header.startswith('bytes='):
        return None
    range_spec = range_header[6:]
    if ',' in range_spec:
        return None
    if range_spec.startswith('-'):
        suffix_len = int(range_spec[1:])
        return (max(0, total_size - suffix_len), total_size - 1)
    if '-' not in range_spec:
        return None
    parts = range_spec.split('-')
    start = int(parts[0])
    if parts[1] == '':
        end = total_size - 1
    else:
        end = int(parts[1])
    if start < 0 or end < 0:
        return None
    if start > end:
        return None
    if start >= total_size:
        return None
    if end >= total_size:
        end = total_size - 1
    return (start, end)


def format_content_range(start: int, end: int, total: int) -> str:
    return f'bytes {start}-{end}/{total}'
