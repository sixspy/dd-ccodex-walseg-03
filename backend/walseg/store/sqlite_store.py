"""连接管理与迁移。"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from walseg.store.schema import SCHEMA_SQL

# 单连接事务内所有语句共用一把写锁，并发投喂在库级串行化。
CONNECT_TIMEOUT_SECONDS = 30


class SqliteStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._local = threading.local()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path, check_same_thread=False, timeout=CONNECT_TIMEOUT_SECONDS
        )
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)
            conn.commit()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _thread_conn(self) -> sqlite3.Connection | None:
        return getattr(self._local, "conn", None)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """单连接事务：BEGIN IMMEDIATE 抢占写锁，内部语句一体提交或回滚。

        嵌套调用直接加入外层事务，不再另起连接（避免自锁）。
        """
        outer = self._thread_conn()
        if outer is not None:
            yield outer
            return
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._local.conn = conn
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()
        finally:
            self._local.conn = None
            conn.close()

    def execute(self, sql: str, params: tuple = ()) -> None:
        conn = self._thread_conn()
        if conn is not None:
            conn.execute(sql, params)
            return
        with self.connection() as conn:
            conn.execute(sql, params)

    def fetchone(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        conn = self._thread_conn()
        if conn is not None:
            return conn.execute(sql, params).fetchone()
        with self.connection() as conn:
            cur = conn.execute(sql, params)
            return cur.fetchone()

    def fetchall(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        conn = self._thread_conn()
        if conn is not None:
            return list(conn.execute(sql, params).fetchall())
        with self.connection() as conn:
            cur = conn.execute(sql, params)
            return list(cur.fetchall())
