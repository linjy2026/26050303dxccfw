import asyncio
import json
import os
from typing import Optional, Dict, Any, Set
from aiohttp import web
from multidict import CIMultiDictProxy

from object_store.config import Config
from object_store.storage import BlockStore, MetaStore, BucketStore
from object_store.multipart import MultipartUploadManager
from object_store.core import ObjectService, DownloadManager, VersionManager, ObjectVersion
from object_store.gc import GarbageCollector, BackupManager, DataScrubber
from object_store.utils.progress import ProgressTracker
from object_store.utils.lock_manager import LockManager
from object_store.api.handlers import (
    APIResponse, success_response, error_response,
    parse_range_header, format_content_range
)


class ObjectStorageServer:
    def __init__(self, config: Optional[Config] = None):
        self._config = config or Config()
        self._config.create_directories()
        self._block_store: Optional[BlockStore] = None
        self._meta_store: Optional[MetaStore] = None
        self._bucket_store: Optional[BucketStore] = None
        self._progress_tracker: Optional[ProgressTracker] = None
        self._lock_manager: Optional[LockManager] = None
        self._upload_manager: Optional[MultipartUploadManager] = None
        self._object_service: Optional[ObjectService] = None
        self._download_manager: Optional[DownloadManager] = None
        self._version_manager: Optional[VersionManager] = None
        self._gc: Optional[GarbageCollector] = None
        self._backup_manager: Optional[BackupManager] = None
        self._scrubber: Optional[DataScrubber] = None
        self._app: Optional[web.Application] = None
        self._runner: Optional[web.AppRunner] = None

    async def start(self) -> None:
        self._block_store = BlockStore(self._config)
        self._meta_store = MetaStore(self._config)
        self._bucket_store = BucketStore(self._config)
        self._progress_tracker = ProgressTracker()
        self._lock_manager = LockManager(
            lock_dir=os.path.join(self._config.base_path, 'locks'),
            timeout_seconds=self._config.lock_timeout_seconds
        )
        self._version_manager = VersionManager(self._config)
        self._upload_manager = MultipartUploadManager(
            self._config,
            self._block_store,
            self._meta_store,
            self._bucket_store,
            self._progress_tracker,
            self._lock_manager
        )
        self._object_service = ObjectService(
            self._config,
            self._block_store,
            self._meta_store,
            self._bucket_store,
            self._upload_manager,
            self._progress_tracker
        )
        self._download_manager = DownloadManager(
            self._config,
            self._block_store,
            self._meta_store,
            self._progress_tracker
        )
        self._gc = GarbageCollector(
            self._config,
            self._block_store,
            self._meta_store
        )
        self._backup_manager = BackupManager(
            self._config,
            self._meta_store
        )
        self._scrubber = DataScrubber(
            self._config,
            self._block_store,
            self._meta_store,
            self._version_manager
        )
        self._app = self._create_application()
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self._config.host, self._config.port)
        await site.start()
        await self._gc.start()
        await self._backup_manager.start()
        if self._config.enable_scrubber:
            await self._scrubber.start()

    async def stop(self) -> None:
        if self._scrubber is not None:
            await self._scrubber.stop()
        if self._backup_manager is not None:
            await self._backup_manager.stop()
        if self._gc is not None:
            await self._gc.stop()
        if self._runner is not None:
            await self._runner.cleanup()
        if self._object_service is not None:
            self._object_service.close()
        if self._download_manager is not None:
            self._download_manager.close()
        if self._upload_manager is not None:
            self._upload_manager.close()
        if self._version_manager is not None:
            self._version_manager.close()
        if self._block_store is not None:
            self._block_store.close()
        if self._meta_store is not None:
            self._meta_store.close()
        if self._bucket_store is not None:
            self._bucket_store.close()

    def _create_application(self) -> web.Application:
        app = web.Application(middlewares=[self._error_middleware])
        app['server'] = self
        app['config'] = self._config
        app.router.add_route('GET', '/', self._handle_root)
        app.router.add_route('GET', '/health', self._handle_health)
        app.router.add_route('PUT', r'/{bucket:[a-z0-9][a-z0-9.-]*}', self._handle_create_bucket)
        app.router.add_route('DELETE', r'/{bucket:[a-z0-9][a-z0-9.-]*}', self._handle_delete_bucket)
        app.router.add_route('GET', r'/{bucket:[a-z0-9][a-z0-9.-]*}', self._handle_list_objects)
        app.router.add_route('PUT', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_put_object)
        app.router.add_route('GET', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_get_object)
        app.router.add_route('HEAD', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_head_object)
        app.router.add_route('DELETE', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_delete_object)
        app.router.add_route('POST', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}?uploads', self._handle_initiate_multipart)
        app.router.add_route('PUT', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_upload_part)
        app.router.add_route('POST', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_complete_multipart)
        app.router.add_route('DELETE', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}', self._handle_abort_multipart)
        app.router.add_route('POST', r'/upload/{upload_id:.+}/resume', self._handle_resume_upload)
        app.router.add_route('GET', r'/upload/{upload_id:.+}/parts', self._handle_list_uploaded_parts)
        app.router.add_route('GET', r'/progress/upload/{upload_id:.+}', self._handle_get_upload_progress)
        app.router.add_route('GET', r'/progress/download/{download_id:.+}', self._handle_get_download_progress)
        app.router.add_route('POST', '/gc', self._handle_run_gc)
        app.router.add_route('GET', '/gc/status', self._handle_gc_status)
        app.router.add_route('GET', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}/versions', self._handle_list_versions)
        app.router.add_route('GET', r'/version/{version_id:.+}', self._handle_get_version)
        app.router.add_route('POST', r'/version/{version_id:.+}/restore', self._handle_restore_version)
        app.router.add_route('DELETE', r'/version/{version_id:.+}', self._handle_delete_version)
        app.router.add_route('POST', '/backup', self._handle_create_backup)
        app.router.add_route('GET', '/backups', self._handle_list_backups)
        app.router.add_route('POST', r'/backup/{backup_id:.+}/restore', self._handle_restore_backup)
        app.router.add_route('GET', '/backup/status', self._handle_backup_status)
        app.router.add_route('POST', '/scrub', self._handle_run_scrub)
        app.router.add_route('GET', '/scrub/status', self._handle_scrub_status)
        app.router.add_route('GET', '/scrub/corrupted', self._handle_get_corrupted_blocks)
        app.router.add_route('GET', r'/{bucket:[a-z0-9][a-z0-9.-]*}/{key:.+}/verify', self._handle_verify_object)
        app.router.add_route('GET', '/stats', self._handle_get_stats)
        return app

    @web.middleware
    async def _error_middleware(self, request, handler):
        try:
            return await handler(request)
        except web.HTTPException:
            raise
        except Exception as e:
            return web.json_response(
                {'success': False, 'error': str(e)},
                status=500
            )

    async def _handle_root(self, request: web.Request) -> web.Response:
        features = [
            'multipart_upload',
            'resume_upload',
            'immediate_delete',
            'streaming_md5',
            'concurrent_locking',
            'disk_space_check',
            'connection_pooling',
            'read_write_locking',
        ]
        if self._config.enable_versioning:
            features.append('versioning')
        if self._config.enable_scrubber:
            features.append('data_scrubber')
        return web.json_response({
            'service': 'ObjectStorage',
            'version': '2.0.0',
            'instance_id': self._config.instance_id,
            'features': features
        })

    async def _handle_health(self, request: web.Request) -> web.Response:
        free_space = self._config.get_free_disk_space()
        connection_stats = self._meta_store.get_stats() if self._meta_store else {}
        return web.json_response({
            'status': 'healthy',
            'free_disk_space_bytes': free_space,
            'min_required_bytes': self._config.min_free_disk_space,
            'connection_pool_stats': connection_stats,
            'versioning_enabled': self._config.enable_versioning,
            'scrubber_enabled': self._config.enable_scrubber
        })

    async def _handle_create_bucket(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        bucket_info = self._bucket_store.create_bucket(bucket)
        if bucket_info is None:
            return web.json_response(
                {'success': False, 'error': 'Bucket already exists or invalid name'},
                status=409
            )
        return web.json_response({
            'success': True,
            'data': {
                'bucket': bucket_info.name,
                'created_at': bucket_info.created_at
            }
        }, status=201)

    async def _handle_delete_bucket(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        if self._bucket_store.delete_bucket(bucket):
            return web.Response(status=204)
        return web.json_response(
            {'success': False, 'error': 'Bucket not found'},
            status=404
        )

    async def _handle_list_objects(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        prefix = request.query.get('prefix', '')
        limit = int(request.query.get('limit', 1000))
        objects = self._object_service.list_objects(bucket, prefix, limit)
        return web.json_response({
            'success': True,
            'data': {
                'bucket': bucket,
                'prefix': prefix,
                'objects': [
                    {
                        'key': obj.key,
                        'size': obj.size,
                        'etag': obj.etag,
                        'md5': obj.md5,
                        'content_type': obj.content_type,
                        'created_at': obj.created_at,
                        'updated_at': obj.updated_at,
                        'metadata': obj.metadata
                    }
                    for obj in objects
                ]
            }
        })

    async def _handle_put_object(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        if 'uploadId' in request.query:
            return await self._handle_upload_part(request)
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        data = await request.read()
        content_type = request.headers.get('Content-Type', 'application/octet-stream')
        metadata = {}
        for header_key, header_value in request.headers.items():
            if header_key.lower().startswith('x-amz-meta-'):
                meta_key = header_key[11:]
                metadata[meta_key] = header_value
        if len(data) > self._config.block_size:
            temp_path = os.path.join(self._config.temp_path, f'temp_{os.urandom(8).hex()}')
            os.makedirs(os.path.dirname(temp_path), exist_ok=True)
            try:
                with open(temp_path, 'wb') as f:
                    f.write(data)
                result = await self._object_service.put_large_file(
                    bucket=bucket,
                    key=key,
                    file_path=temp_path,
                    content_type=content_type,
                    metadata=metadata
                )
            finally:
                if os.path.exists(temp_path):
                    os.remove(temp_path)
        else:
            result = await self._object_service.put_object(
                bucket=bucket,
                key=key,
                data=data,
                content_type=content_type,
                metadata=metadata
            )
        if result.success:
            headers = {
                'ETag': f'"{result.etag}"',
                'Content-MD5': result.md5,
                'X-Upload-Id': result.upload_id or ''
            }
            return web.json_response({
                'success': True,
                'data': {
                    'bucket': result.bucket,
                    'key': result.key,
                    'size': result.size,
                    'etag': result.etag,
                    'md5': result.md5,
                    'upload_id': result.upload_id
                }
            }, headers=headers, status=201)
        return web.json_response(
            {'success': False, 'error': result.error},
            status=500
        )

    async def _handle_get_object(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        version_id = request.query.get('versionId')
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        if version_id and self._version_manager:
            version = self._version_manager.get_version(version_id)
            if version is None:
                return web.json_response(
                    {'success': False, 'error': 'Version not found'},
                    status=404
                )
            from object_store.core.object_service import PutResult
            metadata = {
                'bucket': version.bucket,
                'key': version.key,
                'size': version.size,
                'etag': version.etag,
                'md5': version.md5,
                'content_type': version.content_type,
                'metadata': version.metadata,
                'block_index': version.block_index
            }
        else:
            metadata = self._download_manager.get_object_metadata(bucket, key)
            if metadata is None:
                return web.json_response(
                    {'success': False, 'error': 'Object not found'},
                    status=404
                )
        range_header = request.headers.get('Range')
        range_info = None
        if range_header:
            range_info = parse_range_header(range_header, metadata.size)
        stream = self._download_manager.stream_object(
            bucket=bucket,
            key=key,
            chunk_size=8192,
            range_start=range_info[0] if range_info else None,
            range_end=range_info[1] if range_info else None
        )
        response = web.StreamResponse()
        response.headers['ETag'] = f'"{metadata.etag}"'
        response.headers['Content-MD5'] = metadata.md5
        if metadata.content_type:
            response.headers['Content-Type'] = metadata.content_type
        if range_info:
            start, end = range_info
            content_length = end - start + 1
            response.headers['Content-Length'] = str(content_length)
            response.headers['Content-Range'] = format_content_range(start, end, metadata.size)
            response.set_status(206)
        else:
            response.headers['Content-Length'] = str(metadata.size)
            response.set_status(200)
        if version_id:
            response.headers['X-Version-Id'] = version_id
        for meta_key, meta_value in (metadata.metadata or {}).items():
            response.headers[f'X-Amz-Meta-{meta_key}'] = meta_value
        await response.prepare(request)
        async for chunk in stream:
            await response.write(chunk)
        return response

    async def _handle_head_object(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        if not self._bucket_store.bucket_exists(bucket):
            return web.Response(status=404)
        result = self._object_service.head_object(bucket, key)
        if not result.exists:
            return web.Response(status=404)
        metadata = result.metadata
        headers = {
            'Content-Length': str(metadata.size),
            'ETag': f'"{metadata.etag}"',
            'Content-MD5': metadata.md5,
            'Last-Modified': str(metadata.updated_at)
        }
        if metadata.content_type:
            headers['Content-Type'] = metadata.content_type
        for meta_key, meta_value in metadata.metadata.items():
            headers[f'X-Amz-Meta-{meta_key}'] = meta_value
        return web.Response(headers=headers, status=200)

    async def _delete_blocks_immediately(self, bucket: str, key: str) -> int:
        block_hashes = self._meta_store.get_object_block_hashes(bucket, key)
        deleted_count = 0
        for block_hash in block_hashes:
            if not self._meta_store.is_block_referenced_elsewhere(
                block_hash, exclude_bucket=bucket, exclude_key=key
            ):
                if self._block_store.delete_block(block_hash):
                    deleted_count += 1
        return deleted_count

    async def _handle_delete_object(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        if 'uploadId' in request.query:
            return await self._handle_abort_multipart(request)
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        immediate_delete = request.query.get('immediate', '').lower() == 'true'
        immediate_delete = immediate_delete or self._config.enable_immediate_delete
        try:
            with self._lock_manager.acquire_object_lock(bucket, key):
                if immediate_delete:
                    deleted_blocks = await self._delete_blocks_immediately(bucket, key)
                else:
                    deleted_blocks = 0
                deleted = self._object_service.delete_object(bucket, key)
                if deleted:
                    response_data = {'success': True}
                    if immediate_delete:
                        response_data['deleted_blocks'] = deleted_blocks
                    return web.json_response(response_data, status=204 if not immediate_delete else 200)
                return web.json_response(
                    {'success': False, 'error': 'Object not found'},
                    status=404
                )
        except Exception:
            return web.json_response(
                {'success': False, 'error': 'Failed to acquire lock'},
                status=500
            )

    async def _handle_initiate_multipart(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        try:
            body = await request.json()
        except Exception:
            body = {}
        total_size = body.get('total_size')
        total_parts = body.get('total_parts')
        metadata = body.get('metadata', {})
        if total_size is not None:
            if not self._config.check_disk_space(total_size):
                free = self._config.get_free_disk_space()
                required = total_size + self._config.min_free_disk_space
                return web.json_response({
                    'success': False,
                    'error': f'Insufficient disk space. Free: {free} bytes, Required: {required} bytes'
                }, status=507)
        upload_id = await self._upload_manager.initiate_upload(
            bucket=bucket,
            key=key,
            total_size=total_size,
            total_parts=total_parts,
            metadata=metadata
        )
        if upload_id is None:
            return web.json_response(
                {'success': False, 'error': 'Failed to initiate multipart upload'},
                status=500
            )
        return web.json_response({
            'success': True,
            'data': {
                'bucket': bucket,
                'key': key,
                'upload_id': upload_id
            }
        }, status=201)

    async def _handle_upload_part(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        upload_id = request.query.get('uploadId')
        part_number_str = request.query.get('partNumber')
        if not upload_id or not part_number_str:
            return web.json_response(
                {'success': False, 'error': 'Missing uploadId or partNumber'},
                status=400
            )
        try:
            part_number = int(part_number_str)
        except ValueError:
            return web.json_response(
                {'success': False, 'error': 'Invalid partNumber'},
                status=400
            )
        data = await request.read()
        data_size = len(data)
        if not self._config.check_disk_space(data_size):
            free = self._config.get_free_disk_space()
            required = data_size + self._config.min_free_disk_space
            return web.json_response({
                'success': False,
                'error': f'Insufficient disk space. Free: {free} bytes, Required: {required} bytes'
            }, status=507)
        expected_md5 = request.headers.get('Content-MD5')
        part_info = await self._upload_manager.upload_part(
            upload_id=upload_id,
            part_number=part_number,
            data=data,
            expected_md5=expected_md5
        )
        if part_info is None:
            return web.json_response(
                {'success': False, 'error': 'Failed to upload part'},
                status=400
            )
        return web.json_response({
            'success': True,
            'data': {
                'part_number': part_info.part_number,
                'etag': part_info.etag,
                'size': part_info.size
            }
        }, headers={'ETag': f'"{part_info.etag}"'})

    async def _handle_complete_multipart(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        upload_id = request.query.get('uploadId')
        if not upload_id:
            return web.json_response(
                {'success': False, 'error': 'Missing uploadId'},
                status=400
            )
        try:
            body = await request.json()
        except Exception:
            body = {}
        parts = body.get('parts')
        result = await self._upload_manager.complete_upload(
            upload_id=upload_id,
            parts=parts
        )
        if result is None:
            return web.json_response(
                {'success': False, 'error': 'Upload not found'},
                status=404
            )
        if result.success:
            return web.json_response({
                'success': True,
                'data': {
                    'bucket': result.bucket,
                    'key': result.key,
                    'size': result.size,
                    'etag': result.etag,
                    'md5': result.md5
                }
            }, headers={'ETag': f'"{result.etag}"'})
        if 'Insufficient disk space' in result.error:
            return web.json_response(
                {'success': False, 'error': result.error},
                status=507
            )
        return web.json_response(
            {'success': False, 'error': result.error},
            status=400
        )

    async def _handle_abort_multipart(self, request: web.Request) -> web.Response:
        upload_id = request.query.get('uploadId')
        if not upload_id:
            return web.json_response(
                {'success': False, 'error': 'Missing uploadId'},
                status=400
            )
        if await self._upload_manager.abort_upload(upload_id):
            return web.Response(status=204)
        return web.json_response(
            {'success': False, 'error': 'Upload not found or already completed'},
            status=404
        )

    async def _handle_resume_upload(self, request: web.Request) -> web.Response:
        upload_id = request.match_info['upload_id']
        resume_info = self._upload_manager.resume_upload_session(upload_id)
        if resume_info is None:
            return web.json_response(
                {'success': False, 'error': 'Upload not found or already completed'},
                status=404
            )
        return web.json_response({
            'success': True,
            'data': resume_info
        })

    async def _handle_list_uploaded_parts(self, request: web.Request) -> web.Response:
        upload_id = request.match_info['upload_id']
        parts = self._upload_manager.get_uploaded_parts(upload_id)
        if not parts:
            session = self._upload_manager.get_upload_session(upload_id)
            if session is None:
                return web.json_response(
                    {'success': False, 'error': 'Upload not found'},
                    status=404
                )
        return web.json_response({
            'success': True,
            'data': {
                'upload_id': upload_id,
                'parts': [
                    {
                        'part_number': p.part_number,
                        'size': p.size,
                        'etag': p.etag,
                        'md5': p.md5
                    }
                    for p in parts
                ]
            }
        })

    async def _handle_get_upload_progress(self, request: web.Request) -> web.Response:
        upload_id = request.match_info['upload_id']
        progress = self._progress_tracker.get_upload_progress(upload_id)
        if progress is None:
            return web.json_response(
                {'success': False, 'error': 'Upload not found'},
                status=404
            )
        return web.json_response({
            'success': True,
            'data': {
                'upload_id': progress.upload_id,
                'bucket': progress.bucket,
                'key': progress.key,
                'total_size': progress.total_size,
                'uploaded_size': progress.uploaded_size,
                'percentage': progress.percentage(),
                'total_parts': progress.total_parts,
                'completed_parts': progress.completed_parts,
                'status': progress.status.value,
                'speed_bps': progress.speed_bytes_per_second(),
                'estimated_remaining_seconds': progress.estimated_remaining_seconds(),
                'etag': progress.etag,
                'error_message': progress.error_message
            }
        })

    async def _handle_get_download_progress(self, request: web.Request) -> web.Response:
        download_id = request.match_info['download_id']
        progress = self._progress_tracker.get_download_progress(download_id)
        if progress is None:
            return web.json_response(
                {'success': False, 'error': 'Download not found'},
                status=404
            )
        return web.json_response({
            'success': True,
            'data': {
                'download_id': progress.download_id,
                'bucket': progress.bucket,
                'key': progress.key,
                'total_size': progress.total_size,
                'downloaded_size': progress.downloaded_size,
                'percentage': progress.percentage(),
                'status': progress.status.value,
                'speed_bps': progress.speed_bytes_per_second(),
                'estimated_remaining_seconds': progress.estimated_remaining_seconds(),
                'error_message': progress.error_message
            }
        })

    async def _handle_run_gc(self, request: web.Request) -> web.Response:
        stats = await self._gc.run_gc()
        return web.json_response({
            'success': True,
            'data': {
                'run_time': stats.run_time,
                'total_blocks': stats.total_blocks,
                'referenced_blocks': stats.referenced_blocks,
                'orphan_blocks': stats.orphan_blocks,
                'deleted_blocks': stats.deleted_blocks,
                'deleted_upload_sessions': stats.deleted_upload_sessions,
                'errors': stats.errors
            }
        })

    async def _handle_gc_status(self, request: web.Request) -> web.Response:
        stats = self._gc.get_last_stats()
        return web.json_response({
            'success': True,
            'data': {
                'running': self._gc.is_running(),
                'last_stats': {
                    'run_time': stats.run_time,
                    'total_blocks': stats.total_blocks,
                    'referenced_blocks': stats.referenced_blocks,
                    'orphan_blocks': stats.orphan_blocks,
                    'deleted_blocks': stats.deleted_blocks,
                    'deleted_upload_sessions': stats.deleted_upload_sessions,
                    'errors': stats.errors
                } if stats else None
            }
        })

    async def _handle_list_versions(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        limit = int(request.query.get('limit', 100))
        if not self._config.enable_versioning:
            return web.json_response(
                {'success': False, 'error': 'Versioning is not enabled'},
                status=400
            )
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        versions = self._version_manager.list_versions(bucket, key, limit)
        return web.json_response({
            'success': True,
            'data': {
                'bucket': bucket,
                'key': key,
                'versions': [v.to_dict() for v in versions]
            }
        })

    async def _handle_get_version(self, request: web.Request) -> web.Response:
        version_id = request.match_info['version_id']
        if not self._config.enable_versioning:
            return web.json_response(
                {'success': False, 'error': 'Versioning is not enabled'},
                status=400
            )
        version = self._version_manager.get_version(version_id)
        if version is None:
            return web.json_response(
                {'success': False, 'error': 'Version not found'},
                status=404
            )
        return web.json_response({
            'success': True,
            'data': version.to_dict()
        })

    async def _handle_restore_version(self, request: web.Request) -> web.Response:
        version_id = request.match_info['version_id']
        if not self._config.enable_versioning:
            return web.json_response(
                {'success': False, 'error': 'Versioning is not enabled'},
                status=400
            )
        try:
            with self._lock_manager.acquire_object_lock(
                'temp', 'temp'
            ):
                obj = self._version_manager.restore_version(version_id)
                if obj is None:
                    return web.json_response(
                        {'success': False, 'error': 'Version not found or failed to restore'},
                        status=404
                    )
                return web.json_response({
                    'success': True,
                    'data': {
                        'bucket': obj.bucket,
                        'key': obj.key,
                        'size': obj.size,
                        'etag': obj.etag,
                        'md5': obj.md5,
                        'restored_at': obj.updated_at
                    }
                })
        except Exception:
            return web.json_response(
                {'success': False, 'error': 'Failed to restore version'},
                status=500
            )

    async def _handle_delete_version(self, request: web.Request) -> web.Response:
        version_id = request.match_info['version_id']
        if not self._config.enable_versioning:
            return web.json_response(
                {'success': False, 'error': 'Versioning is not enabled'},
                status=400
            )
        if self._version_manager.delete_version(version_id):
            return web.Response(status=204)
        return web.json_response(
            {'success': False, 'error': 'Version not found'},
            status=404
        )

    async def _handle_create_backup(self, request: web.Request) -> web.Response:
        stats = await self._backup_manager.create_backup()
        if stats is None:
            return web.json_response(
                {'success': False, 'error': 'Failed to create backup'},
                status=500
            )
        return web.json_response({
            'success': True,
            'data': {
                'backup_id': stats.backup_id,
                'created_at': stats.created_at,
                'size_bytes': stats.size_bytes,
                'is_valid': stats.is_valid
            }
        })

    async def _handle_list_backups(self, request: web.Request) -> web.Response:
        backups = self._backup_manager.list_backups()
        return web.json_response({
            'success': True,
            'data': {
                'backups': [
                    {
                        'backup_id': b.backup_id,
                        'created_at': b.created_at,
                        'size_bytes': b.size_bytes,
                        'is_valid': b.is_valid
                    }
                    for b in backups
                ]
            }
        })

    async def _handle_restore_backup(self, request: web.Request) -> web.Response:
        backup_id = request.match_info['backup_id']
        if self._backup_manager.restore_backup(backup_id):
            return web.json_response({
                'success': True,
                'data': {
                    'backup_id': backup_id,
                    'restored_at': time.time()
                }
            })
        return web.json_response(
            {'success': False, 'error': 'Backup not found or failed to restore'},
            status=404
        )

    async def _handle_backup_status(self, request: web.Request) -> web.Response:
        last_backup = self._backup_manager.get_last_backup()
        return web.json_response({
            'success': True,
            'data': {
                'running': self._backup_manager.is_running(),
                'last_backup': {
                    'backup_id': last_backup.backup_id,
                    'created_at': last_backup.created_at,
                    'size_bytes': last_backup.size_bytes
                } if last_backup else None
            }
        })

    async def _handle_run_scrub(self, request: web.Request) -> web.Response:
        stats = await self._scrubber.run_scrub()
        return web.json_response({
            'success': True,
            'data': {
                'run_time': stats.run_time,
                'total_blocks_scanned': stats.total_blocks_scanned,
                'corrupted_blocks': stats.corrupted_blocks,
                'missing_blocks': stats.missing_blocks,
                'errors': stats.errors,
                'corrupted_block_hashes': stats.corrupted_block_hashes
            }
        })

    async def _handle_scrub_status(self, request: web.Request) -> web.Response:
        stats = self._scrubber.get_last_stats()
        return web.json_response({
            'success': True,
            'data': {
                'running': self._scrubber.is_running(),
                'scrubber_enabled': self._config.enable_scrubber,
                'last_stats': {
                    'run_time': stats.run_time,
                    'total_blocks_scanned': stats.total_blocks_scanned,
                    'corrupted_blocks': stats.corrupted_blocks,
                    'missing_blocks': stats.missing_blocks,
                    'errors': stats.errors
                } if stats else None
            }
        })

    async def _handle_get_corrupted_blocks(self, request: web.Request) -> web.Response:
        corrupted = self._scrubber.get_corrupted_blocks()
        return web.json_response({
            'success': True,
            'data': {
                'corrupted_count': len(corrupted),
                'corrupted_block_hashes': list(corrupted)
            }
        })

    async def _handle_verify_object(self, request: web.Request) -> web.Response:
        bucket = request.match_info['bucket']
        key = request.match_info['key']
        version_id = request.query.get('versionId')
        if not self._bucket_store.bucket_exists(bucket):
            return web.json_response(
                {'success': False, 'error': 'Bucket not found'},
                status=404
            )
        result = await self._scrubber.verify_object(bucket, key, version_id)
        return web.json_response({
            'success': True,
            'data': result
        })

    async def _handle_get_stats(self, request: web.Request) -> web.Response:
        connection_stats = self._meta_store.get_stats() if self._meta_store else {}
        return web.json_response({
            'success': True,
            'data': {
                'connection_pool': connection_stats,
                'versioning_enabled': self._config.enable_versioning,
                'scrubber_enabled': self._config.enable_scrubber,
                'scrubber_running': self._scrubber.is_running() if self._scrubber else False,
                'backup_running': self._backup_manager.is_running() if self._backup_manager else False,
                'gc_running': self._gc.is_running() if self._gc else False
            }
        })


def create_app(config: Optional[Config] = None) -> web.Application:
    server = ObjectStorageServer(config)
    return server._create_application()
