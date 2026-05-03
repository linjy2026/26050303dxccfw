import asyncio
import os
import shutil
import tempfile
import hashlib
import unittest
from unittest.mock import patch

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, BucketStore, ObjectMetadata
from object_store.multipart import MultipartUploadManager
from object_store.core import ObjectService, DownloadManager
from object_store.gc import GarbageCollector
from object_store.utils.progress import ProgressTracker
from object_store.utils.checksum import compute_md5
from object_store.utils.memory_map import MemoryMappedReader, MemoryMappedWriter
from object_store.utils.lock_manager import LockManager


class TestBlockStore(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(base_path=self.temp_dir)
        self.block_store = BlockStore(self.config)

    def tearDown(self):
        self.block_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_store_and_get_block(self):
        test_data = b'Hello, World!'
        block_hash = self.block_store.store_block(test_data)
        self.assertIsNotNone(block_hash)
        retrieved = self.block_store.get_block(block_hash)
        self.assertEqual(retrieved, test_data)

    def test_block_exists(self):
        test_data = b'Test block data'
        block_hash = self.block_store.store_block(test_data)
        self.assertTrue(self.block_store.block_exists(block_hash))
        self.assertFalse(self.block_store.block_exists('non-existent-hash'))

    def test_delete_block(self):
        test_data = b'Data to delete'
        block_hash = self.block_store.store_block(test_data)
        self.assertTrue(self.block_store.delete_block(block_hash))
        self.assertFalse(self.block_store.block_exists(block_hash))


class TestMetaStore(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(base_path=self.temp_dir)
        self.meta_store = MetaStore(self.config)

    def tearDown(self):
        self.meta_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_put_and_get_object(self):
        block_index = [{'hash': 'test-hash', 'offset': 0, 'size': 100, 'part_number': 1}]
        metadata = {'Author': 'Test'}
        obj = self.meta_store.put_object(
            bucket='test-bucket',
            key='test-key',
            size=100,
            md5='test-md5',
            etag='test-etag',
            block_index=block_index,
            content_type='text/plain',
            metadata=metadata
        )
        self.assertIsNotNone(obj)
        retrieved = self.meta_store.get_object('test-bucket', 'test-key')
        self.assertIsNotNone(retrieved)
        self.assertEqual(retrieved.size, 100)
        self.assertEqual(retrieved.md5, 'test-md5')
        self.assertEqual(retrieved.metadata, metadata)

    def test_delete_object(self):
        block_index = [{'hash': 'test-hash', 'offset': 0, 'size': 100, 'part_number': 1}]
        self.meta_store.put_object(
            bucket='test-bucket',
            key='test-key',
            size=100,
            md5='test-md5',
            etag='test-etag',
            block_index=block_index
        )
        deleted = self.meta_store.delete_object('test-bucket', 'test-key')
        self.assertIsNotNone(deleted)
        self.assertIsNone(self.meta_store.get_object('test-bucket', 'test-key'))

    def test_upload_session(self):
        session = self.meta_store.create_upload_session(
            upload_id='test-upload-id',
            bucket='test-bucket',
            key='test-key',
            block_size=8 * 1024 * 1024,
            total_size=1000000,
            total_parts=5
        )
        self.assertIsNotNone(session)
        retrieved = self.meta_store.get_upload_session('test-upload-id')
        self.assertIsNotNone(retrieved)
        self.assertEqual(retrieved.bucket, 'test-bucket')


class TestBucketStore(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(base_path=self.temp_dir)
        self.bucket_store = BucketStore(self.config)

    def tearDown(self):
        self.bucket_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_create_bucket(self):
        bucket = self.bucket_store.create_bucket('my-bucket')
        self.assertIsNotNone(bucket)
        self.assertEqual(bucket.name, 'my-bucket')
        self.assertTrue(self.bucket_store.bucket_exists('my-bucket'))

    def test_create_duplicate_bucket(self):
        self.bucket_store.create_bucket('test-bucket')
        duplicate = self.bucket_store.create_bucket('test-bucket')
        self.assertIsNone(duplicate)

    def test_delete_bucket(self):
        self.bucket_store.create_bucket('to-delete')
        self.assertTrue(self.bucket_store.delete_bucket('to-delete'))
        self.assertFalse(self.bucket_store.bucket_exists('to-delete'))

    def test_list_buckets(self):
        self.bucket_store.create_bucket('bucket1')
        self.bucket_store.create_bucket('bucket2')
        buckets = self.bucket_store.list_buckets()
        self.assertEqual(len(buckets), 2)


class TestMultipartUploadManager(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(base_path=self.temp_dir, block_size=1024)
        self.block_store = BlockStore(self.config)
        self.meta_store = MetaStore(self.config)
        self.bucket_store = BucketStore(self.config)
        self.progress_tracker = ProgressTracker()
        self.lock_manager = LockManager(
            lock_dir=os.path.join(self.temp_dir, 'locks'),
            timeout_seconds=self.config.lock_timeout_seconds
        )
        self.upload_manager = MultipartUploadManager(
            self.config, self.block_store, self.meta_store,
            self.bucket_store, self.progress_tracker, self.lock_manager
        )
        self.bucket_store.create_bucket('test-bucket')

    def tearDown(self):
        self.upload_manager.close()
        self.meta_store.close()
        self.bucket_store.close()
        self.block_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_initiate_upload(self):
        upload_id = await self.upload_manager.initiate_upload(
            bucket='test-bucket',
            key='test-file',
            total_size=5000,
            total_parts=5
        )
        self.assertIsNotNone(upload_id)
        session = self.upload_manager.get_upload_session(upload_id)
        self.assertIsNotNone(session)

    async def test_upload_single_part(self):
        result = await self.upload_manager.upload_single_part(
            bucket='test-bucket',
            key='small-file',
            data=b'Small test data'
        )
        self.assertTrue(result.success)
        self.assertGreater(result.size, 0)

    async def test_complete_multipart_upload(self):
        upload_id = await self.upload_manager.initiate_upload(
            bucket='test-bucket',
            key='multi-part-file',
            total_size=200,
            total_parts=2
        )
        part1_data = b'Part 1 data ' * 10
        part2_data = b'Part 2 data ' * 10
        await self.upload_manager.upload_part(upload_id, 1, part1_data)
        await self.upload_manager.upload_part(upload_id, 2, part2_data)
        result = await self.upload_manager.complete_upload(upload_id)
        self.assertTrue(result.success)
        self.assertEqual(result.size, len(part1_data) + len(part2_data))


class TestObjectService(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(base_path=self.temp_dir, block_size=1024)
        self.block_store = BlockStore(self.config)
        self.meta_store = MetaStore(self.config)
        self.bucket_store = BucketStore(self.config)
        self.progress_tracker = ProgressTracker()
        self.lock_manager = LockManager(
            lock_dir=os.path.join(self.temp_dir, 'locks'),
            timeout_seconds=self.config.lock_timeout_seconds
        )
        self.upload_manager = MultipartUploadManager(
            self.config, self.block_store, self.meta_store,
            self.bucket_store, self.progress_tracker, self.lock_manager
        )
        self.object_service = ObjectService(
            self.config, self.block_store, self.meta_store,
            self.bucket_store, self.upload_manager, self.progress_tracker
        )
        self.bucket_store.create_bucket('test-bucket')

    def tearDown(self):
        self.object_service.close()
        self.upload_manager.close()
        self.meta_store.close()
        self.bucket_store.close()
        self.block_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_put_and_get_object(self):
        test_data = b'This is test data for object service'
        put_result = await self.object_service.put_object(
            bucket='test-bucket',
            key='test-key',
            data=test_data
        )
        self.assertTrue(put_result.success)
        get_result = await self.object_service.get_object('test-bucket', 'test-key')
        self.assertTrue(get_result.success)
        self.assertEqual(get_result.data, test_data)

    async def test_head_object(self):
        test_data = b'Head test data'
        await self.object_service.put_object(
            bucket='test-bucket',
            key='head-test',
            data=test_data
        )
        head_result = self.object_service.head_object('test-bucket', 'head-test')
        self.assertTrue(head_result.exists)
        self.assertIsNotNone(head_result.metadata)

    async def test_delete_object(self):
        test_data = b'Delete me'
        await self.object_service.put_object(
            bucket='test-bucket',
            key='delete-test',
            data=test_data
        )
        deleted = self.object_service.delete_object('test-bucket', 'delete-test')
        self.assertTrue(deleted)
        head_result = self.object_service.head_object('test-bucket', 'delete-test')
        self.assertFalse(head_result.exists)

    async def test_put_large_file(self):
        test_file = os.path.join(self.temp_dir, 'large_test_file.bin')
        test_data = os.urandom(5000)
        with open(test_file, 'wb') as f:
            f.write(test_data)
        result = await self.object_service.put_large_file(
            bucket='test-bucket',
            key='large-file',
            file_path=test_file,
            use_mmap=True
        )
        self.assertTrue(result.success)
        get_result = await self.object_service.get_object('test-bucket', 'large-file')
        self.assertTrue(get_result.success)
        self.assertEqual(get_result.data, test_data)


class TestGarbageCollector(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = Config(
            base_path=self.temp_dir, 
            orphan_block_ttl_seconds=1,
            upload_session_ttl_seconds=1
        )
        self.block_store = BlockStore(self.config)
        self.meta_store = MetaStore(self.config)
        self.gc = GarbageCollector(self.config, self.block_store, self.meta_store)

    def tearDown(self):
        self.meta_store.close()
        self.block_store.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_detect_orphan_blocks(self):
        orphan_data = b'Orphan block data'
        orphan_hash = self.block_store.store_block(orphan_data)
        referenced_data = b'Referenced block data'
        referenced_hash = self.block_store.store_block(referenced_data)
        block_index = [{'hash': referenced_hash, 'offset': 0, 'size': len(referenced_data), 'part_number': 1}]
        self.meta_store.put_object(
            bucket='test',
            key='test',
            size=len(referenced_data),
            md5='test',
            etag='test',
            block_index=block_index
        )
        stats = await self.gc.run_gc()
        self.assertEqual(stats.total_blocks, 2)
        self.assertEqual(stats.referenced_blocks, 1)


class TestMemoryMap(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_memory_mapped_reader(self):
        test_file = os.path.join(self.temp_dir, 'reader_test.bin')
        test_data = b'Memory mapped test data ' * 1000
        with open(test_file, 'wb') as f:
            f.write(test_data)
        with MemoryMappedReader(test_file) as reader:
            self.assertEqual(reader.size, len(test_data))
            data = reader.read()
            self.assertEqual(data, test_data)

    def test_memory_mapped_reader_range(self):
        test_file = os.path.join(self.temp_dir, 'range_test.bin')
        test_data = b'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
        with open(test_file, 'wb') as f:
            f.write(test_data)
        with MemoryMappedReader(test_file, offset=5, length=10) as reader:
            data = reader.read()
            self.assertEqual(data, b'FGHIJKLMNO')

    def test_memory_mapped_writer(self):
        test_file = os.path.join(self.temp_dir, 'writer_test.bin')
        test_data = b'Written via memory map ' * 500
        with MemoryMappedWriter(test_file, len(test_data)) as writer:
            writer.write(test_data)
            self.assertEqual(writer.written_size, len(test_data))
        with open(test_file, 'rb') as f:
            content = f.read()
            self.assertEqual(content, test_data)


class TestChecksum(unittest.TestCase):
    def test_compute_md5(self):
        data = b'Test data for MD5'
        expected = hashlib.md5(data).hexdigest()
        result = compute_md5(data)
        self.assertEqual(result, expected)

    def test_compute_md5_stream(self):
        import io
        data = b'Stream data for MD5 test'
        stream = io.BytesIO(data)
        expected = hashlib.md5(data).hexdigest()
        from object_store.utils.checksum import compute_md5_stream
        result = compute_md5_stream(stream)
        self.assertEqual(result, expected)


def run_async_test(coro):
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    return loop.run_until_complete(coro)


if __name__ == '__main__':
    unittest.main()
