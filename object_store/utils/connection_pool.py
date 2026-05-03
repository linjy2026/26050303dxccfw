import sqlite3
import threading
import queue
import time
from contextlib import contextmanager
from typing import Optional, List
import logging

logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)


class ConnectionPool:
    def __init__(
        self,
        db_path: str,
        pool_size: int = 10,
        max_idle_seconds: float = 300.0
    ):
        self._db_path = db_path
        self._pool_size = pool_size
        self._max_idle_seconds = max_idle_seconds
        self._pool: queue.Queue = queue.Queue(maxsize=pool_size)
        self._lock = threading.Lock()
        self._total_connections = 0
        self._closed = False
        self._init_pool()

    def _init_pool(self) -> None:
        for _ in range(self._pool_size):
            conn = self._create_connection()
            if conn is not None:
                self._pool.put(conn)

    def _create_connection(self) -> Optional[sqlite3.Connection]:
        try:
            conn = sqlite3.connect(
                self._db_path,
                check_same_thread=False,
                isolation_level=None
            )
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA cache_size=-2000")
            conn.row_factory = sqlite3.Row
            with self._lock:
                self._total_connections += 1
            return conn
        except Exception as e:
            logger.error(f"Failed to create connection: {e}")
            return None

    def _close_connection(self, conn: sqlite3.Connection) -> None:
        try:
            conn.close()
            with self._lock:
                self._total_connections -= 1
        except Exception as e:
            logger.warning(f"Failed to close connection: {e}")

    @contextmanager
    def get_connection(self):
        if self._closed:
            raise RuntimeError("Connection pool is closed")

        conn = None
        try:
            try:
                conn = self._pool.get(timeout=5.0)
            except queue.Empty:
                with self._lock:
                    if self._total_connections < self._pool_size * 2:
                        conn = self._create_connection()
                if conn is None:
                    conn = self._pool.get(timeout=10.0)

            yield conn

        finally:
            if conn is not None and not self._closed:
                try:
                    self._pool.put(conn, timeout=1.0)
                except queue.Full:
                    self._close_connection(conn)

    def get_stats(self) -> dict:
        with self._lock:
            return {
                'pool_size': self._pool_size,
                'total_connections': self._total_connections,
                'available_connections': self._pool.qsize(),
                'closed': self._closed
            }

    def close(self) -> None:
        self._closed = True
        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                self._close_connection(conn)
            except queue.Empty:
                break


class ReadWriteLock:
    def __init__(self):
        self._read_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._readers = 0
        self._readers_lock = threading.Lock()

    @contextmanager
    def acquire_read(self):
        with self._readers_lock:
            self._readers += 1
            if self._readers == 1:
                self._write_lock.acquire()
        try:
            yield
        finally:
            with self._readers_lock:
                self._readers -= 1
                if self._readers == 0:
                    self._write_lock.release()

    @contextmanager
    def acquire_write(self):
        self._write_lock.acquire()
        try:
            yield
        finally:
            self._write_lock.release()
