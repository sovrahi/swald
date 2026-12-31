import asyncio
import contextvars
import logging
from contextlib import asynccontextmanager
from typing import Any

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS bridges (
    id TEXT PRIMARY KEY,
    parent_bridge_id TEXT,
    kind TEXT NOT NULL DEFAULT 'channel',
    sync_id TEXT
);

CREATE TABLE IF NOT EXISTS bridge_rooms (
    bridge_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    PRIMARY KEY (bridge_id, connection_id, room_id),
    FOREIGN KEY (bridge_id) REFERENCES bridges(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS message_links (
    connection_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    bridge_id TEXT NOT NULL,
    linked_connection_id TEXT NOT NULL,
    linked_message_id TEXT NOT NULL,
    room_id TEXT NOT NULL DEFAULT '',
    linked_room_id TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (connection_id, message_id, bridge_id, linked_connection_id, linked_message_id)
);

CREATE INDEX IF NOT EXISTS idx_message_links_source
    ON message_links(connection_id, message_id);

CREATE TABLE IF NOT EXISTS thread_links (
    bridge_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    linked_connection_id TEXT NOT NULL,
    linked_thread_id TEXT NOT NULL,
    PRIMARY KEY (connection_id, thread_id, linked_connection_id, linked_thread_id)
);

CREATE INDEX IF NOT EXISTS idx_thread_links_source
    ON thread_links(connection_id, thread_id);

CREATE TABLE IF NOT EXISTS bridged_reactions (
    bridge_id TEXT NOT NULL,
    source_connection_id TEXT NOT NULL,
    source_message_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    emoji_key TEXT NOT NULL,
    target_connection_id TEXT NOT NULL,
    target_room_id TEXT NOT NULL,
    target_message_id TEXT NOT NULL,
    PRIMARY KEY (
        bridge_id,
        source_connection_id,
        source_message_id,
        user_id,
        emoji_key,
        target_connection_id,
        target_message_id
    )
);

CREATE INDEX IF NOT EXISTS idx_bridged_reactions_target
    ON bridged_reactions(target_connection_id, target_message_id, emoji_key);

CREATE INDEX IF NOT EXISTS idx_bridged_reactions_source
    ON bridged_reactions(source_connection_id, source_message_id, user_id, emoji_key);

CREATE TABLE IF NOT EXISTS traversed_bridges (
    connection_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    bridge_id TEXT NOT NULL,
    PRIMARY KEY (connection_id, message_id, bridge_id)
);

CREATE TABLE IF NOT EXISTS temporary_codes (
    code TEXT PRIMARY KEY,
    bridge_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);
"""


class SQLiteBackend:
    def __init__(self, path: str):
        self.path = path
        self._lock = asyncio.Lock()
        self._in_tx: contextvars.ContextVar[bool] = contextvars.ContextVar(
            "swald_sqlite_in_tx", default=False
        )

    async def connect(self):
        import aiosqlite

        self.db = await aiosqlite.connect(self.path, isolation_level=None)
        await self.db.execute("PRAGMA foreign_keys = ON")
        await self.db.executescript(SCHEMA)
        await self._migrate()
        await self.db.commit()

    async def _table_columns(self, table: str) -> set[str]:
        cursor = await self.db.execute(f"PRAGMA table_info({table})")
        rows = await cursor.fetchall()
        return {row[1] for row in rows}

    async def _table_pk_columns(self, table: str) -> list[str]:
        cursor = await self.db.execute(f"PRAGMA table_info({table})")
        rows = await cursor.fetchall()
        pks = [(row[5], row[1]) for row in rows if row[5] > 0]
        pks.sort()
        return [name for _, name in pks]

    async def _migrate(self) -> None:
        column_additions = [
            ("bridges", "parent_bridge_id", "TEXT"),
            ("bridges", "kind", "TEXT NOT NULL DEFAULT 'channel'"),
            ("bridges", "sync_id", "TEXT"),
            ("message_links", "room_id", "TEXT NOT NULL DEFAULT ''"),
            ("message_links", "linked_room_id", "TEXT NOT NULL DEFAULT ''"),
        ]
        for table, column, col_def in column_additions:
            existing_cols = await self._table_columns(table)
            if column not in existing_cols:
                logger.info("Adding SQLite column %s.%s", table, column)
                await self.db.execute(
                    f"ALTER TABLE {table} ADD COLUMN {column} {col_def}"
                )

        migrations = [
            (
                "bridge_rooms",
                ["bridge_id", "connection_id", "room_id"],
                (
                    "CREATE TABLE bridge_rooms_new ("
                    "bridge_id TEXT NOT NULL, "
                    "connection_id TEXT NOT NULL, "
                    "room_id TEXT NOT NULL, "
                    "PRIMARY KEY (bridge_id, connection_id, room_id), "
                    "FOREIGN KEY (bridge_id) REFERENCES bridges(id) ON DELETE CASCADE)"
                ),
                "bridge_id, connection_id, room_id",
                None,
            ),
            (
                "message_links",
                [
                    "connection_id",
                    "message_id",
                    "bridge_id",
                    "linked_connection_id",
                    "linked_message_id",
                ],
                (
                    "CREATE TABLE message_links_new ("
                    "connection_id TEXT NOT NULL, "
                    "message_id TEXT NOT NULL, "
                    "bridge_id TEXT NOT NULL, "
                    "linked_connection_id TEXT NOT NULL, "
                    "linked_message_id TEXT NOT NULL, "
                    "room_id TEXT NOT NULL DEFAULT '', "
                    "linked_room_id TEXT NOT NULL DEFAULT '', "
                    "PRIMARY KEY (connection_id, message_id, bridge_id, linked_connection_id, linked_message_id))"
                ),
                "connection_id, message_id, bridge_id, linked_connection_id, linked_message_id, room_id, linked_room_id",
                (
                    "CREATE INDEX IF NOT EXISTS idx_message_links_source "
                    "ON message_links(connection_id, message_id)"
                ),
            ),
            (
                "thread_links",
                [
                    "connection_id",
                    "thread_id",
                    "linked_connection_id",
                    "linked_thread_id",
                ],
                (
                    "CREATE TABLE thread_links_new ("
                    "bridge_id TEXT NOT NULL, "
                    "connection_id TEXT NOT NULL, "
                    "thread_id TEXT NOT NULL, "
                    "linked_connection_id TEXT NOT NULL, "
                    "linked_thread_id TEXT NOT NULL, "
                    "PRIMARY KEY (connection_id, thread_id, linked_connection_id, linked_thread_id))"
                ),
                "bridge_id, connection_id, thread_id, linked_connection_id, linked_thread_id",
                (
                    "CREATE INDEX IF NOT EXISTS idx_thread_links_source "
                    "ON thread_links(connection_id, thread_id)"
                ),
            ),
        ]
        for table, expected_pk, create_sql, cols, index_sql in migrations:
            current_pk = await self._table_pk_columns(table)
            if current_pk == expected_pk:
                continue
            logger.info("Migrating SQLite table %s primary key to %s", table, expected_pk)
            await self.db.execute("PRAGMA foreign_keys = OFF")
            await self.db.execute("BEGIN IMMEDIATE")
            try:
                await self.db.execute(create_sql)
                await self.db.execute(
                    f"INSERT OR IGNORE INTO {table}_new ({cols}) SELECT {cols} FROM {table}"
                )
                await self.db.execute(f"DROP TABLE {table}")
                await self.db.execute(f"ALTER TABLE {table}_new RENAME TO {table}")
                if index_sql:
                    await self.db.execute(index_sql)
                await self.db.execute("COMMIT")
            except BaseException:
                await self.db.execute("ROLLBACK")
                raise
            finally:
                await self.db.execute("PRAGMA foreign_keys = ON")

    async def close(self):
        await self.db.close()

    def _q(self, n: int) -> str:
        return ", ".join(["?"] * n)

    @asynccontextmanager
    async def _guard(self):
        if self._in_tx.get():
            yield
            return
        async with self._lock:
            yield

    async def execute(self, sql: str, params: tuple = ()) -> Any:
        async with self._guard():
            return await self.db.execute(sql, params)

    async def fetchone(self, sql: str, params: tuple = ()) -> tuple | None:
        async with self._guard():
            cursor = await self.db.execute(sql, params)
            return await cursor.fetchone()

    async def fetchall(self, sql: str, params: tuple = ()) -> list[tuple]:
        async with self._guard():
            cursor = await self.db.execute(sql, params)
            return await cursor.fetchall()

    async def execute_many(self, sql: str, params_list: list[tuple]):
        async with self._guard():
            await self.db.executemany(sql, params_list)

    @asynccontextmanager
    async def transaction(self):
        if self._in_tx.get():
            yield self.db
            return
        async with self._lock:
            token = self._in_tx.set(True)
            try:
                await self.db.execute("BEGIN IMMEDIATE")
                try:
                    yield self.db
                except BaseException:
                    await self.db.execute("ROLLBACK")
                    raise
                else:
                    await self.db.execute("COMMIT")
            finally:
                self._in_tx.reset(token)

    def insert_ignore(self, table: str, columns: list[str], values: tuple) -> str:
        cols = ", ".join(columns)
        return (
            f"INSERT OR IGNORE INTO {table} ({cols}) "
            f"VALUES ({self._q(len(columns))})"
        )

    def upsert(
        self, table: str, columns: list[str], values: tuple,
        conflict_columns: list[str], update_columns: list[str]
    ) -> str:
        cols = ", ".join(columns)
        conflict = ", ".join(conflict_columns)
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_columns)
        return (
            f"INSERT INTO {table} ({cols}) VALUES ({self._q(len(columns))}) "
            f"ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
        )


class PostgresBackend:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.db: Any = None
        self._max_retries = 3
        self._retry_delay = 1.0
        # TODO: Meh
        self._tx_conn: "contextvars.ContextVar[Any]" = contextvars.ContextVar(
            "swald_pg_tx_conn", default=None
        )

    async def connect(self):
        import asyncpg

        for attempt in range(self._max_retries):
            try:
                if self.db:
                    try:
                        await self.db.close()
                    except Exception as close_err:
                        logger.debug(f"Error closing old pool: {close_err}")
                self.db = await asyncpg.create_pool(self.dsn)
                for statement in SCHEMA.split(";"):
                    stmt = statement.strip()
                    if stmt:
                        await self.db.execute(stmt)
                await self._migrate()
                logger.info("PostgreSQL connected (pool)")
                return
            except Exception as e:
                logger.error(
                    f"PostgreSQL connection failed (attempt {attempt + 1}/{self._max_retries}): {e}"
                )
                if attempt < self._max_retries - 1:
                    import asyncio
                    await asyncio.sleep(self._retry_delay * (attempt + 1))
        raise RuntimeError("Failed to connect to PostgreSQL after all retries")

    async def _migrate(self) -> None:
        column_additions = [
            "ALTER TABLE bridges ADD COLUMN IF NOT EXISTS parent_bridge_id TEXT",
            "ALTER TABLE bridges ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'channel'",
            "ALTER TABLE bridges ADD COLUMN IF NOT EXISTS sync_id TEXT",
            "ALTER TABLE message_links ADD COLUMN IF NOT EXISTS room_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE message_links ADD COLUMN IF NOT EXISTS linked_room_id TEXT NOT NULL DEFAULT ''",
        ]
        for stmt in column_additions:
            await self.db.execute(stmt)

        migrations = [
            ("bridge_rooms", ["bridge_id", "connection_id", "room_id"]),
            (
                "message_links",
                [
                    "connection_id",
                    "message_id",
                    "bridge_id",
                    "linked_connection_id",
                    "linked_message_id",
                ],
            ),
            (
                "thread_links",
                [
                    "connection_id",
                    "thread_id",
                    "linked_connection_id",
                    "linked_thread_id",
                ],
            ),
        ]
        for table, expected_pk in migrations:
            rows = await self.db.fetch(
                "SELECT a.attname "
                "FROM pg_index i "
                "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
                "WHERE i.indrelid = $1::regclass AND i.indisprimary "
                "ORDER BY array_position(i.indkey, a.attnum)",
                table,
            )
            current_pk = [row[0] for row in rows]
            if current_pk == expected_pk:
                continue
            logger.info("Migrating PostgreSQL table %s primary key to %s", table, expected_pk)
            cols = ", ".join(expected_pk)
            await self.db.execute(
                f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {table}_pkey"
            )
            await self.db.execute(
                f"ALTER TABLE {table} ADD PRIMARY KEY ({cols})"
            )

    async def _reconnect(self):
        logger.warning("Attempting PostgreSQL reconnection...")
        await self.connect()

    async def close(self):
        await self.db.close()

    def _conn(self):
        return self._tx_conn.get() or self.db

    async def execute(self, sql: str, params: tuple = ()) -> Any:
        for attempt in range(self._max_retries):
            try:
                return await self._conn().execute(sql, *params)
            except Exception as e:
                logger.warning(f"PostgreSQL execute failed: {e}")
                if self._tx_conn.get() is not None:
                    raise
                if attempt < self._max_retries - 1:
                    await self._reconnect()
                else:
                    raise

    async def fetchone(self, sql: str, params: tuple = ()) -> tuple | None:
        for attempt in range(self._max_retries):
            try:
                return await self._conn().fetchrow(sql, *params)
            except Exception as e:
                logger.warning(f"PostgreSQL fetchone failed: {e}")
                if self._tx_conn.get() is not None:
                    raise
                if attempt < self._max_retries - 1:
                    await self._reconnect()
                else:
                    raise

    async def fetchall(self, sql: str, params: tuple = ()) -> list[tuple]:
        for attempt in range(self._max_retries):
            try:
                return await self._conn().fetch(sql, *params)
            except Exception as e:
                logger.warning(f"PostgreSQL fetchall failed: {e}")
                if self._tx_conn.get() is not None:
                    raise
                if attempt < self._max_retries - 1:
                    await self._reconnect()
                else:
                    raise

    async def execute_many(self, sql: str, params_list: list[tuple]):
        for attempt in range(self._max_retries):
            try:
                await self._conn().executemany(sql, params_list)
                return
            except Exception as e:
                logger.warning(f"PostgreSQL execute_many failed: {e}")
                if self._tx_conn.get() is not None:
                    raise
                if attempt < self._max_retries - 1:
                    await self._reconnect()
                else:
                    raise

    @asynccontextmanager
    async def transaction(self):
        async with self.db.acquire() as conn:
            token = self._tx_conn.set(conn)
            try:
                async with conn.transaction():
                    yield conn
            finally:
                self._tx_conn.reset(token)

    def insert_ignore(self, table: str, columns: list[str], values: tuple) -> str:
        cols = ", ".join(columns)
        placeholders = ", ".join(f"${i+1}" for i in range(len(columns)))
        return (
            f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT DO NOTHING"
        )

    def upsert(
        self, table: str, columns: list[str], values: tuple,
        conflict_columns: list[str], update_columns: list[str]
    ) -> str:
        cols = ", ".join(columns)
        placeholders = ", ".join(f"${i+1}" for i in range(len(columns)))
        conflict = ", ".join(conflict_columns)
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_columns)
        return (
            f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
        )


class Database:
    def __init__(self, backend: SQLiteBackend | PostgresBackend):
        self.backend = backend

    @classmethod
    def from_config(cls, path: str | None = None, postgres_dsn: str | None = None):
        if postgres_dsn:
            logger.info("Using PostgreSQL backend")
            return cls(PostgresBackend(postgres_dsn))
        db_path = path or "swald.db"
        logger.info(f"Using SQLite backend at {db_path}")
        return cls(SQLiteBackend(db_path))

    async def connect(self):
        await self.backend.connect()
        await self._migrate_thread_links_to_child_bridges()
        logger.info("Database initialized")

    async def _migrate_thread_links_to_child_bridges(self) -> None:
        rows = await self.backend.fetchall(
            "SELECT bridge_id, connection_id, thread_id, "
            "linked_connection_id, linked_thread_id FROM thread_links"
        )
        if not rows:
            return
        import uuid

        by_parent: dict[str, dict[tuple[str, str], set[tuple[str, str]]]] = {}
        for parent_bid, c1, t1, c2, t2 in rows:
            adj = by_parent.setdefault(parent_bid, {})
            n1 = (c1, t1)
            n2 = (c2, t2)
            adj.setdefault(n1, set()).add(n2)
            adj.setdefault(n2, set()).add(n1)

        async with self.transaction():
            for parent_bid, adj in by_parent.items():
                visited: set[tuple[str, str]] = set()
                for node in adj:
                    if node in visited:
                        continue
                    comp: list[tuple[str, str]] = []
                    stack = [node]
                    visited.add(node)
                    while stack:
                        cur = stack.pop()
                        comp.append(cur)
                        for nxt in adj.get(cur, ()):
                            if nxt not in visited:
                                visited.add(nxt)
                                stack.append(nxt)
                    existing_bid = None
                    for cid, tid in comp:
                        existing = await self.get_thread_bridge(cid, tid)
                        if existing:
                            existing_bid = existing
                            break
                    if not existing_bid:
                        existing_bid = f"th-{uuid.uuid4().hex[:8]}"
                        await self.backend.execute(
                            "INSERT INTO bridges (id, parent_bridge_id, kind) "
                            "VALUES ($1, $2, $3)",
                            (existing_bid, parent_bid, "thread"),
                        )
                    for cid, tid in comp:
                        await self.add_room_to_bridge(existing_bid, cid, tid)
            await self.backend.execute("DELETE FROM thread_links")
        logger.info("Migrated %d legacy thread_links row(s) to child thread bridges", len(rows))

    async def close(self):
        await self.backend.close()

    @asynccontextmanager
    async def transaction(self):
        async with self.backend.transaction():
            yield self.backend

    async def get_matching_bridges(
        self, connection_id: str, room_id: str
    ) -> list[str]:
        rows = await self.backend.fetchall(
            "SELECT bridge_id FROM bridge_rooms "
            "WHERE connection_id = $1 AND room_id = $2",
            (connection_id, room_id),
        )
        return [row[0] for row in rows]

    async def get_room_id(self, bridge_id: str, connection_id: str) -> str | None:
        row = await self.backend.fetchone(
            "SELECT room_id FROM bridge_rooms "
            "WHERE bridge_id = $1 AND connection_id = $2",
            (bridge_id, connection_id),
        )
        return row[0] if row else None

    async def get_room_ids(self, bridge_id: str, connection_id: str) -> list[str]:
        rows = await self.backend.fetchall(
            "SELECT room_id FROM bridge_rooms "
            "WHERE bridge_id = $1 AND connection_id = $2",
            (bridge_id, connection_id),
        )
        return [row[0] for row in rows]

    async def get_bridge_rooms(self, bridge_id: str) -> list[tuple[str, str]]:
        rows = await self.backend.fetchall(
            "SELECT connection_id, room_id FROM bridge_rooms "
            "WHERE bridge_id = $1",
            (bridge_id,),
        )
        return [(row[0], row[1]) for row in rows]

    async def get_bridge_connections(self, bridge_id: str) -> dict[str, str]:
        rows = await self.get_bridge_rooms(bridge_id)
        return {cid: rid for cid, rid in rows}

    async def get_linked_room_id(
        self,
        source_connection_id: str,
        source_room_id: str,
        target_connection_id: str,
    ) -> str | None:
        row = await self.backend.fetchone(
            "SELECT b.room_id FROM bridge_rooms a "
            "JOIN bridge_rooms b ON a.bridge_id = b.bridge_id "
            "WHERE a.connection_id = $1 AND a.room_id = $2 "
            "AND b.connection_id = $3 LIMIT 1",
            (source_connection_id, source_room_id, target_connection_id),
        )
        return row[0] if row else None

    async def has_been_traversed(
        self, connection_id: str, message_id: str, bridge_id: str
    ) -> bool:
        row = await self.backend.fetchone(
            "SELECT 1 FROM traversed_bridges "
            "WHERE connection_id = $1 AND message_id = $2 AND bridge_id = $3",
            (connection_id, message_id, bridge_id),
        )
        return row is not None

    async def mark_traversed(
        self, connection_id: str, message_id: str, bridge_id: str
    ):
        sql = self.backend.insert_ignore(
            "traversed_bridges",
            ["connection_id", "message_id", "bridge_id"],
            (connection_id, message_id, bridge_id),
        )
        await self.backend.execute(sql, (connection_id, message_id, bridge_id))

    async def remove_traversed_bridges(self, connection_id: str, message_id: str):
        await self.backend.execute(
            "DELETE FROM traversed_bridges "
            "WHERE connection_id = $1 AND message_id = $2",
            (connection_id, message_id),
        )

    async def get_message_links(
        self, connection_id: str, message_id: str
    ) -> list[dict[str, Any]]:
        rows = await self.backend.fetchall(
            "SELECT bridge_id, linked_connection_id, linked_message_id, "
            "room_id, linked_room_id "
            "FROM message_links "
            "WHERE connection_id = $1 AND message_id = $2",
            (connection_id, message_id),
        )
        return [
            {
                "bridge_id": row[0],
                "linked_connection_id": row[1],
                "linked_message_id": row[2],
                "room_id": row[3] or "",
                "linked_room_id": row[4] or "",
            }
            for row in rows
        ]

    async def add_message_link(
        self,
        connection_id: str,
        message_id: str,
        bridge_id: str,
        linked_connection_id: str,
        linked_message_id: str,
        room_id: str = "",
        linked_room_id: str = "",
    ):
        sql = self.backend.insert_ignore(
            "message_links",
            [
                "connection_id",
                "message_id",
                "bridge_id",
                "linked_connection_id",
                "linked_message_id",
                "room_id",
                "linked_room_id",
            ],
            (
                connection_id,
                message_id,
                bridge_id,
                linked_connection_id,
                linked_message_id,
                room_id,
                linked_room_id,
            ),
        )
        await self.backend.execute(sql, (
            connection_id,
            message_id,
            bridge_id,
            linked_connection_id,
            linked_message_id,
            room_id,
            linked_room_id,
        ))

    async def remove_message_links(self, connection_id: str, message_id: str):
        await self.backend.execute(
            "DELETE FROM message_links "
            "WHERE connection_id = $1 AND message_id = $2",
            (connection_id, message_id),
        )

    async def remove_specific_link(
        self,
        connection_id: str,
        message_id: str,
        bridge_id: str,
        linked_connection_id: str,
    ):
        await self.backend.execute(
            "DELETE FROM message_links "
            "WHERE connection_id = $1 AND message_id = $2 "
            "AND bridge_id = $3 AND linked_connection_id = $4",
            (connection_id, message_id, bridge_id, linked_connection_id),
        )

    async def add_temporary_code(
        self,
        code: str,
        bridge_id: str,
        connection_id: str,
        room_id: str,
        expires_at: float,
    ):
        await self.backend.execute(
            "INSERT INTO temporary_codes "
            "(code, bridge_id, connection_id, room_id, expires_at) "
            "VALUES ($1, $2, $3, $4, $5)",
            (code, bridge_id, connection_id, room_id, expires_at),
        )

    async def get_temporary_code(self, code: str) -> dict[str, Any] | None:
        row = await self.backend.fetchone(
            "SELECT bridge_id, connection_id, room_id, expires_at "
            "FROM temporary_codes WHERE code = $1",
            (code,),
        )
        if not row:
            return None
        return {
            "bridge_id": row[0],
            "connection_id": row[1],
            "room_id": row[2],
            "expires_at": row[3],
        }

    async def remove_temporary_code(self, code: str):
        await self.backend.execute(
            "DELETE FROM temporary_codes WHERE code = $1", (code,)
        )

    async def cleanup_expired_codes(self, now: float):
        await self.backend.execute(
            "DELETE FROM temporary_codes WHERE expires_at < $1", (now,)
        )

    async def record_bridged_message(
        self,
        source_connection_id: str,
        source_message_id: str,
        bridge_id: str,
        target_connection_id: str,
        target_message_id: str,
        source_room_id: str = "",
        target_room_id: str = "",
    ):
        async with self.transaction():
            await self.add_message_link(
                source_connection_id,
                source_message_id,
                bridge_id,
                target_connection_id,
                target_message_id,
                room_id=source_room_id,
                linked_room_id=target_room_id,
            )
            await self.add_message_link(
                target_connection_id,
                target_message_id,
                bridge_id,
                source_connection_id,
                source_message_id,
                room_id=target_room_id,
                linked_room_id=source_room_id,
            )
            await self.mark_traversed(source_connection_id, source_message_id, bridge_id)

    async def delete_bridged_message(
        self, connection_id: str, message_id: str
    ):
        links = await self.get_message_links(connection_id, message_id)
        if not links:
            return []

        async with self.transaction():
            await self.remove_message_links(connection_id, message_id)
            await self.remove_traversed_bridges(connection_id, message_id)
            await self.remove_reactions_for_message(connection_id, message_id)
            for link in links:
                await self.remove_specific_link(
                    link["linked_connection_id"],
                    link["linked_message_id"],
                    link["bridge_id"],
                    connection_id,
                )

        return links

    async def add_bridged_reaction(
        self,
        bridge_id: str,
        source_connection_id: str,
        source_message_id: str,
        user_id: str,
        emoji_key: str,
        target_connection_id: str,
        target_room_id: str,
        target_message_id: str,
    ) -> bool:
        """Record a remote user's reaction on a target message.

        Returns True if the target previously had 0 remote reactions for this
        emoji (meaning the bot should add its reaction now btw).
        """
        async with self.transaction():
            before_row = await self.backend.fetchone(
                "SELECT COUNT(*) FROM bridged_reactions "
                "WHERE target_connection_id = $1 AND target_message_id = $2 "
                "AND emoji_key = $3",
                (target_connection_id, target_message_id, emoji_key),
            )
            before_count = int(before_row[0]) if before_row else 0
            sql = self.backend.insert_ignore(
                "bridged_reactions",
                [
                    "bridge_id",
                    "source_connection_id",
                    "source_message_id",
                    "user_id",
                    "emoji_key",
                    "target_connection_id",
                    "target_room_id",
                    "target_message_id",
                ],
                (
                    bridge_id,
                    source_connection_id,
                    source_message_id,
                    user_id,
                    emoji_key,
                    target_connection_id,
                    target_room_id,
                    target_message_id,
                ),
            )
            await self.backend.execute(
                sql,
                (
                    bridge_id,
                    source_connection_id,
                    source_message_id,
                    user_id,
                    emoji_key,
                    target_connection_id,
                    target_room_id,
                    target_message_id,
                ),
            )
            return before_count == 0

    async def remove_bridged_reaction(
        self,
        source_connection_id: str,
        source_message_id: str,
        user_id: str,
        emoji_key: str,
    ) -> list[tuple[str, str, str]]:
        """Remove a remote user's reaction records.

        Returns the list of (target_connection_id, target_room_id, target_message_id)
        tuples whose remaining reaction count for this emoji dropped to 0.
        """
        async with self.transaction():
            rows = await self.backend.fetchall(
                "SELECT target_connection_id, target_room_id, target_message_id "
                "FROM bridged_reactions "
                "WHERE source_connection_id = $1 AND source_message_id = $2 "
                "AND user_id = $3 AND emoji_key = $4",
                (source_connection_id, source_message_id, user_id, emoji_key),
            )
            if not rows:
                return []
            await self.backend.execute(
                "DELETE FROM bridged_reactions "
                "WHERE source_connection_id = $1 AND source_message_id = $2 "
                "AND user_id = $3 AND emoji_key = $4",
                (source_connection_id, source_message_id, user_id, emoji_key),
            )
            to_remove: list[tuple[str, str, str]] = []
            seen: set[tuple[str, str]] = set()
            for target_conn, target_room, target_msg in rows:
                key = (target_conn, target_msg)
                if key in seen:
                    continue
                seen.add(key)
                rem_row = await self.backend.fetchone(
                    "SELECT COUNT(*) FROM bridged_reactions "
                    "WHERE target_connection_id = $1 AND target_message_id = $2 "
                    "AND emoji_key = $3",
                    (target_conn, target_msg, emoji_key),
                )
                if (int(rem_row[0]) if rem_row else 0) == 0:
                    to_remove.append((target_conn, target_room, target_msg))
            return to_remove

    async def remove_reactions_for_message(
        self, connection_id: str, message_id: str
    ) -> None:
        await self.backend.execute(
            "DELETE FROM bridged_reactions "
            "WHERE (source_connection_id = $1 AND source_message_id = $2) "
            "OR (target_connection_id = $1 AND target_message_id = $2)",
            (connection_id, message_id),
        )

    async def create_thread_bridge(
        self,
        thread_bridge_id: str,
        parent_bridge_id: str,
        rooms: list[tuple[str, str]],
    ) -> None:
        async with self.transaction():
            sql = self.backend.insert_ignore(
                "bridges",
                ["id", "parent_bridge_id", "kind"],
                (thread_bridge_id, parent_bridge_id, "thread"),
            )
            await self.backend.execute(
                sql, (thread_bridge_id, parent_bridge_id, "thread")
            )
            for conn_id, thread_id in rooms:
                await self.add_room_to_bridge(thread_bridge_id, conn_id, thread_id)

    async def get_bridge_meta(self, bridge_id: str) -> dict[str, Any] | None:
        row = await self.backend.fetchone(
            "SELECT id, parent_bridge_id, kind, sync_id "
            "FROM bridges WHERE id = $1",
            (bridge_id,),
        )
        if not row:
            return None
        return {
            "id": row[0],
            "parent_bridge_id": row[1],
            "kind": row[2] or "channel",
            "sync_id": row[3],
        }

    async def get_thread_bridge(
        self, connection_id: str, thread_id: str
    ) -> str | None:
        row = await self.backend.fetchone(
            "SELECT b.id FROM bridges b "
            "JOIN bridge_rooms br ON b.id = br.bridge_id "
            "WHERE b.kind = 'thread' "
            "AND br.connection_id = $1 AND br.room_id = $2 LIMIT 1",
            (connection_id, thread_id),
        )
        return row[0] if row else None

    async def get_child_bridges(self, parent_bridge_id: str) -> list[str]:
        rows = await self.backend.fetchall(
            "SELECT id FROM bridges WHERE parent_bridge_id = $1",
            (parent_bridge_id,),
        )
        return [row[0] for row in rows]

    async def add_thread_link(
        self,
        connection_id: str,
        thread_id: str,
        bridge_id: str,
        linked_connection_id: str,
        linked_thread_id: str,
    ):
        sql = self.backend.insert_ignore(
            "thread_links",
            ["connection_id", "thread_id", "bridge_id",
             "linked_connection_id", "linked_thread_id"],
            (connection_id, thread_id, bridge_id,
             linked_connection_id, linked_thread_id),
        )
        await self.backend.execute(sql, (
            connection_id, thread_id, bridge_id,
            linked_connection_id, linked_thread_id,
        ))

    async def get_thread_links(
        self, connection_id: str, thread_id: str
    ) -> list[dict[str, Any]]:
        rows = await self.backend.fetchall(
            "SELECT bridge_id, linked_connection_id, linked_thread_id "
            "FROM thread_links "
            "WHERE connection_id = $1 AND thread_id = $2",
            (connection_id, thread_id),
        )
        return [
            {
                "bridge_id": row[0],
                "linked_connection_id": row[1],
                "linked_thread_id": row[2],
            }
            for row in rows
        ]

    async def remove_thread_links(self, connection_id: str, thread_id: str):
        await self.backend.execute(
            "DELETE FROM thread_links "
            "WHERE (connection_id = $1 AND thread_id = $2) "
            "OR (linked_connection_id = $1 AND linked_thread_id = $2)",
            (connection_id, thread_id),
        )

    async def create_bridge(
        self, bridge_id: str, connection_id: str, room_id: str
    ):
        async with self.transaction():
            await self.backend.execute(
                "INSERT INTO bridges (id) VALUES ($1)", (bridge_id,)
            )
            await self.backend.execute(
                "INSERT INTO bridge_rooms (bridge_id, connection_id, room_id) "
                "VALUES ($1, $2, $3)",
                (bridge_id, connection_id, room_id),
            )

    async def join_bridge(
        self, bridge_id: str, code: str, connection_id: str, room_id: str
    ):
        async with self.transaction():
            await self.add_room_to_bridge(bridge_id, connection_id, room_id)
            await self.remove_temporary_code(code)

    async def add_room_to_bridge(
        self, bridge_id: str, connection_id: str, room_id: str
    ):
        sql = self.backend.insert_ignore(
            "bridge_rooms",
            ["bridge_id", "connection_id", "room_id"],
            (bridge_id, connection_id, room_id),
        )
        await self.backend.execute(sql, (bridge_id, connection_id, room_id))

    async def create_bridge_with_room(
        self, bridge_id: str, connection_id: str, room_id: str
    ):
        await self.backend.execute(
            "INSERT INTO bridges (id) VALUES ($1)", (bridge_id,)
        )
        await self.add_room_to_bridge(bridge_id, connection_id, room_id)

    async def leave_bridge(
        self, bridge_id: str, connection_id: str, room_id: str
    ) -> bool:
        async with self.transaction():
            await self.backend.execute(
                "DELETE FROM bridge_rooms "
                "WHERE bridge_id = $1 AND connection_id = $2 AND room_id = $3",
                (bridge_id, connection_id, room_id),
            )
            rooms = await self.get_bridge_rooms(bridge_id)
            if not rooms:
                await self.backend.execute(
                    "DELETE FROM bridges WHERE id = $1", (bridge_id,)
                )
                return True
        return False
