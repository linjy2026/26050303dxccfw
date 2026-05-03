import asyncio
import argparse
import os

from object_store.config import Config
from object_store.api.server import ObjectStorageServer


def main():
    parser = argparse.ArgumentParser(description='High Performance Object Storage Service')
    parser.add_argument('--host', type=str, default='127.0.0.1', help='Host to bind')
    parser.add_argument('--port', type=int, default=8080, help='Port to listen')
    parser.add_argument('--storage-path', type=str, default=None, help='Storage base path')
    parser.add_argument('--block-size', type=int, default=8*1024*1024, help='Block size in bytes')
    parser.add_argument('--max-parts', type=int, default=10000, help='Maximum number of parts')
    parser.add_argument('--gc-interval', type=int, default=300, help='GC interval in seconds')
    
    args = parser.parse_args()
    
    config = Config(
        host=args.host,
        port=args.port,
        block_size=args.block_size,
        max_parts=args.max_parts,
        gc_interval_seconds=args.gc_interval
    )
    
    if args.storage_path:
        config.base_path = args.storage_path
        config.create_directories()
    
    server = ObjectStorageServer(config)
    
    async def run_server():
        await server.start()
        print(f'Object Storage Service running on http://{config.host}:{config.port}')
        print(f'Storage path: {config.base_path}')
        print(f'Block size: {config.block_size} bytes')
        print(f'Max parts: {config.max_parts}')
        print('Press Ctrl+C to stop...')
        
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
        finally:
            await server.stop()
            print('Server stopped.')
    
    try:
        asyncio.run(run_server())
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
