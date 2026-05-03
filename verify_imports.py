#!/usr/bin/env python
"""验证所有模块导入"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def verify_imports():
    print("=" * 50)
    print("验证模块导入...")
    print("=" * 50)
    
    try:
        from object_store.config import Config
        print("[OK] Config 导入成功")
    except Exception as e:
        print("[ERROR] Config 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.utils.checksum import compute_md5
        from object_store.utils.progress import ProgressTracker
        from object_store.utils.memory_map import MemoryMappedReader, MemoryMappedWriter
        from object_store.utils.helpers import generate_id
        print("[OK] Utils 导入成功")
    except Exception as e:
        print("[ERROR] Utils 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.storage.block_store import BlockStore
        from object_store.storage.meta_store import MetaStore
        from object_store.storage.bucket_store import BucketStore
        print("[OK] Storage 导入成功")
    except Exception as e:
        print("[ERROR] Storage 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.multipart.upload_manager import MultipartUploadManager
        print("[OK] Multipart 导入成功")
    except Exception as e:
        print("[ERROR] Multipart 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.core.object_service import ObjectService
        from object_store.core.download_manager import DownloadManager
        print("[OK] Core 导入成功")
    except Exception as e:
        print("[ERROR] Core 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.gc.garbage_collector import GarbageCollector
        print("[OK] GC 导入成功")
    except Exception as e:
        print("[ERROR] GC 导入失败: {}".format(e))
        return False
    
    try:
        from object_store.api.server import ObjectStorageServer
        print("[OK] API Server 导入成功")
    except Exception as e:
        print("[ERROR] API Server 导入失败: {}".format(e))
        return False
    
    print()
    print("=" * 50)
    print("所有模块导入成功!")
    print("=" * 50)
    return True


if __name__ == "__main__":
    verify_imports()
