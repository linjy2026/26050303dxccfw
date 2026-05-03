"""
高性能对象存储服务使用示例
"""

import asyncio
import aiohttp
import json
import hashlib


class ObjectStorageClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8080"):
        self.base_url = base_url

    async def create_bucket(self, bucket_name: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.put(f"{self.base_url}/{bucket_name}") as resp:
                return await resp.json()

    async def delete_bucket(self, bucket_name: str) -> int:
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"{self.base_url}/{bucket_name}") as resp:
                return resp.status

    async def put_object(self, bucket: str, key: str, data: bytes, metadata: dict = None) -> dict:
        headers = {}
        if metadata:
            for k, v in metadata.items():
                headers[f"X-Amz-Meta-{k}"] = v
        async with aiohttp.ClientSession() as session:
            async with session.put(f"{self.base_url}/{bucket}/{key}", data=data, headers=headers) as resp:
                return await resp.json()

    async def get_object(self, bucket: str, key: str) -> bytes:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.base_url}/{bucket}/{key}") as resp:
                return await resp.read()

    async def head_object(self, bucket: str, key: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.head(f"{self.base_url}/{bucket}/{key}") as resp:
                return {
                    "status": resp.status,
                    "headers": dict(resp.headers)
                }

    async def delete_object(self, bucket: str, key: str) -> int:
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"{self.base_url}/{bucket}/{key}") as resp:
                return resp.status

    async def initiate_multipart(self, bucket: str, key: str, total_size: int = None) -> dict:
        body = {}
        if total_size:
            body["total_size"] = total_size
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.base_url}/{bucket}/{key}?uploads", json=body) as resp:
                return await resp.json()

    async def upload_part(self, bucket: str, key: str, upload_id: str, part_number: int, data: bytes) -> dict:
        async with aiohttp.ClientSession() as session:
            url = f"{self.base_url}/{bucket}/{key}?uploadId={upload_id}&partNumber={part_number}"
            async with session.put(url, data=data) as resp:
                return await resp.json()

    async def complete_multipart(self, bucket: str, key: str, upload_id: str, parts: list = None) -> dict:
        body = {}
        if parts:
            body["parts"] = parts
        async with aiohttp.ClientSession() as session:
            url = f"{self.base_url}/{bucket}/{key}?uploadId={upload_id}"
            async with session.post(url, json=body) as resp:
                return await resp.json()

    async def abort_multipart(self, bucket: str, key: str, upload_id: str) -> int:
        async with aiohttp.ClientSession() as session:
            url = f"{self.base_url}/{bucket}/{key}?uploadId={upload_id}"
            async with session.delete(url) as resp:
                return resp.status

    async def get_upload_progress(self, upload_id: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.base_url}/progress/upload/{upload_id}") as resp:
                return await resp.json()

    async def resume_upload(self, upload_id: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.base_url}/upload/{upload_id}/resume") as resp:
                return await resp.json()

    async def list_uploaded_parts(self, upload_id: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.base_url}/upload/{upload_id}/parts") as resp:
                return await resp.json()

    async def delete_object_immediate(self, bucket: str, key: str) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"{self.base_url}/{bucket}/{key}?immediate=true") as resp:
                if resp.status == 204:
                    return {"success": True}
                return await resp.json()

    async def run_gc(self) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.base_url}/gc") as resp:
                return await resp.json()

    async def get_health(self) -> dict:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.base_url}/health") as resp:
                return await resp.json()


async def demo():
    print("=" * 60)
    print("高性能对象存储服务 - 使用示例")
    print("=" * 60)
    
    client = ObjectStorageClient()
    
    print("\n1. 创建桶 (my-bucket)")
    result = await client.create_bucket("my-bucket")
    print(f"   结果: {json.dumps(result, indent=2)}")
    
    print("\n2. 上传小对象")
    test_data = b"Hello, Object Storage!"
    result = await client.put_object(
        bucket="my-bucket",
        key="hello.txt",
        data=test_data,
        metadata={"author": "test", "description": "sample file"}
    )
    print(f"   结果: {json.dumps(result, indent=2)}")
    
    print("\n3. 下载对象")
    downloaded = await client.get_object("my-bucket", "hello.txt")
    print(f"   内容: {downloaded}")
    print(f"   匹配: {downloaded == test_data}")
    
    print("\n4. 查询对象元数据 (HEAD)")
    head_result = await client.head_object("my-bucket", "hello.txt")
    print(f"   状态码: {head_result['status']}")
    print(f"   响应头: {json.dumps(head_result['headers'], indent=4)}")
    
    print("\n5. 分块上传示例")
    block_size = 1024
    total_parts = 3
    total_size = block_size * total_parts
    
    print(f"   初始化分块上传 ({total_parts} 块)...")
    init_result = await client.initiate_multipart(
        bucket="my-bucket",
        key="large-file.bin",
        total_size=total_size
    )
    print(f"   结果: {json.dumps(init_result, indent=2)}")
    
    upload_id = init_result["data"]["upload_id"]
    
    print(f"   上传分块...")
    parts_info = []
    for part_number in range(1, total_parts + 1):
        part_data = f"Part {part_number} data " * 50
        part_data = part_data.encode()[:block_size]
        part_result = await client.upload_part(
            bucket="my-bucket",
            key="large-file.bin",
            upload_id=upload_id,
            part_number=part_number,
            data=part_data
        )
        print(f"   分块 {part_number}: {part_result}")
        parts_info.append({
            "part_number": part_number,
            "etag": part_result["data"]["etag"]
        })
    
    print(f"\n   查询上传进度...")
    progress = await client.get_upload_progress(upload_id)
    print(f"   进度: {json.dumps(progress, indent=2)}")
    
    print(f"\n   完成分块上传...")
    complete_result = await client.complete_multipart(
        bucket="my-bucket",
        key="large-file.bin",
        upload_id=upload_id
    )
    print(f"   结果: {json.dumps(complete_result, indent=2)}")
    
    print("\n6. 手动触发GC")
    gc_result = await client.run_gc()
    print(f"   GC结果: {json.dumps(gc_result, indent=2)}")
    
    print("\n7. 删除对象")
    delete_status = await client.delete_object("my-bucket", "hello.txt")
    print(f"   状态码: {delete_status}")
    
    print("\n8. 删除桶")
    bucket_delete_status = await client.delete_bucket("my-bucket")
    print(f"   状态码: {bucket_delete_status}")
    
    print("\n" + "=" * 60)
    print("示例执行完成!")
    print("=" * 60)


if __name__ == "__main__":
    print("\n注意: 请先启动服务器: python main.py")
    print("然后再运行此示例程序\n")
    asyncio.run(demo())
