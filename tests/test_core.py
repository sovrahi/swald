from __future__ import annotations

import logging
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import aiosqlite

import swald
from swald.config import DEFAULT_MAX_ATTACHMENT_BRIDGE, load_config
from swald.database import Database, PostgresBackend, SQLiteBackend
from swald.recent import RecentIds


class RecentIdsTests(unittest.TestCase):
    def test_recent_ids_eviction_and_move_to_end(self) -> None:
        recent = RecentIds(maxlen=3)
        recent.add(1)
        recent.add(2)
        recent.add(3)
        # Touching 1 keeps it most recent so 2 gets evicted next
        recent.add(1)
        recent.add(4)

        self.assertIn(1, recent)
        self.assertIn(3, recent)
        self.assertIn(4, recent)
        self.assertNotIn(2, recent)


class ConfigTests(unittest.TestCase):
    def test_missing_config_raises(self) -> None:
        with self.assertRaises(FileNotFoundError):
            load_config("/nonexistent/path/swald.yml")

    def test_load_config_units_token_file_and_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            token_path = root / "stoat.token"
            token_path.write_text("  stoat-secret-token \n")
            cfg_path = root / "swald.yml"
            cfg_path.write_text(
                f"""
command-prefix: "!sw "
maxAttachmentBridge: "2GB"
logToFile: true
connections:
  dc:
    type: discord
    token: dc-token
  st:
    type: stoat
    tokenFile: "{token_path}"
  fx:
    type: fluxer
    token: fx-token
    url: https://fx.example
  sb:
    type: spacebar
    token: sb-token
    api: https://api.sb.example
    gateway: wss://gw.sb.example
    cdn: https://cdn.sb.example
  no-type:
    token: orphan
  no-token:
    type: discord
"""
            )
            with patch.dict(os.environ, {"POSTGRES_CONN": "postgres://user:pw@host/db"}):
                cfg = load_config(str(cfg_path))

            self.assertEqual(cfg.command_prefix, "!sw ")
            self.assertEqual(cfg.max_attachment_bridge, 2 * 1024 * 1024 * 1024)
            self.assertTrue(cfg.log_to_file)
            self.assertEqual(cfg.postgres_dsn, "postgres://user:pw@host/db")
            self.assertEqual([c.name for c in cfg.connections], ["dc", "st", "fx", "sb"])
            self.assertEqual(cfg.connections[1].token, "stoat-secret-token")
            self.assertEqual(cfg.connections[2].url, "https://fx.example")
            self.assertEqual(cfg.connections[3].api, "https://api.sb.example")
            self.assertEqual(cfg.connections[3].gateway, "wss://gw.sb.example")
            self.assertEqual(cfg.connections[3].cdn, "https://cdn.sb.example")

    def test_load_config_size_variants_and_missing_token_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            for raw, expected in [
                ("50MB", 50 * 1024 * 1024),
                ("1024B", 1024),
                ("4096", 4096),
                (12345, 12345),
            ]:
                p = root / "c.yml"
                p.write_text(f"maxAttachmentBridge: {raw}\nconnections: {{}}\n")
                cfg = load_config(str(p))
                self.assertEqual(cfg.max_attachment_bridge, expected)
                self.assertEqual(cfg.command_prefix, "!bridge ")

            p_default = root / "default.yml"
            p_default.write_text("connections: {}\n")
            self.assertEqual(
                load_config(str(p_default)).max_attachment_bridge,
                DEFAULT_MAX_ATTACHMENT_BRIDGE,
            )

            p_bad = root / "bad.yml"
            p_bad.write_text(
                "connections:\n  x:\n    type: discord\n    tokenFile: /no/such/token.txt\n"
            )
            with self.assertRaises(FileNotFoundError):
                load_config(str(p_bad))


class LoggingAndImportHelperTests(unittest.TestCase):
    def test_color_formatter_and_stream_color_detection(self) -> None:
        fmt = swald._ColorFormatter()
        warn_rec = logging.LogRecord("test", logging.WARNING, __file__, 1, "heads up", (), None)
        rendered = fmt.format(warn_rec)
        self.assertIn("\x1b[33mWARNING\x1b[0m", rendered)
        self.assertIn("\x1b[33mheads up\x1b[0m", rendered)

        custom_rec = logging.LogRecord("test", 15, __file__, 1, "plain", (), None)
        self.assertNotIn("\x1b[", fmt.format(custom_rec))

        fake_tty = MagicMock()
        fake_tty.isatty.return_value = True
        with patch.dict(os.environ, {}, clear=True):
            self.assertTrue(swald._stream_supports_color(fake_tty))
        with patch.dict(os.environ, {"NO_COLOR": "1"}, clear=True):
            self.assertFalse(swald._stream_supports_color(fake_tty))
        with patch.dict(os.environ, {"FORCE_COLOR": "1"}, clear=True):
            self.assertTrue(swald._stream_supports_color(object()))

    def test_import_protocol_all_known_types(self) -> None:
        for proto_type in ("discord", "fluxer", "spacebar", "stoat"):
            cls = swald._import_protocol(proto_type)
            self.assertTrue(callable(cls))


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.db = Database.from_config(":memory:")
        await self.db.connect()

    async def asyncTearDown(self) -> None:
        await self.db.close()

    async def test_bridge_room_codes_messages_and_threads_lifecycle(self) -> None:
        await self.db.create_bridge("b1", "dc", "r1")
        await self.db.add_temporary_code("CODE1234", "b1", "dc", "r1", 9999999999.0)
        await self.db.add_temporary_code("OLD00000", "b1", "dc", "r1", 10.0)
        await self.db.cleanup_expired_codes(100.0)
        self.assertIsNone(await self.db.get_temporary_code("OLD00000"))

        code_info = await self.db.get_temporary_code("CODE1234")
        self.assertIsNotNone(code_info)
        self.assertEqual(code_info["bridge_id"], "b1")

        await self.db.join_bridge("b1", "CODE1234", "st", "r2")
        self.assertIsNone(await self.db.get_temporary_code("CODE1234"))
        self.assertEqual(await self.db.get_matching_bridges("dc", "r1"), ["b1"])
        self.assertEqual(await self.db.get_matching_bridges("st", "r2"), ["b1"])
        self.assertEqual(await self.db.get_room_id("b1", "st"), "r2")
        self.assertEqual(await self.db.get_room_ids("b1", "st"), ["r2"])
        self.assertEqual(
            set(await self.db.get_bridge_rooms("b1")),
            {("dc", "r1"), ("st", "r2")},
        )
        self.assertEqual(
            await self.db.get_bridge_connections("b1"),
            {"dc": "r1", "st": "r2"},
        )

        # Two rooms on the same connection in one bridge are supported
        await self.db.add_room_to_bridge("b1", "dc", "r1b")
        self.assertEqual(set(await self.db.get_room_ids("b1", "dc")), {"r1", "r1b"})

        # Message links and traversal
        await self.db.record_bridged_message("dc", "m1", "b1", "st", "m2")
        self.assertTrue(await self.db.has_been_traversed("dc", "m1", "b1"))
        self.assertFalse(await self.db.has_been_traversed("st", "m2", "b1"))
        links_dc = await self.db.get_message_links("dc", "m1")
        links_st = await self.db.get_message_links("st", "m2")
        self.assertEqual(links_dc[0]["linked_message_id"], "m2")
        self.assertEqual(links_st[0]["linked_message_id"], "m1")

        deleted_links = await self.db.delete_bridged_message("dc", "m1")
        self.assertEqual(len(deleted_links), 1)
        self.assertEqual(await self.db.get_message_links("dc", "m1"), [])
        self.assertEqual(await self.db.get_message_links("st", "m2"), [])
        self.assertFalse(await self.db.has_been_traversed("dc", "m1", "b1"))

        # Thread links
        await self.db.add_thread_link("dc", "t1", "b1", "st", "t2")
        await self.db.add_thread_link("st", "t2", "b1", "dc", "t1")
        self.assertEqual(
            await self.db.get_thread_links("dc", "t1"),
            [{"bridge_id": "b1", "linked_connection_id": "st", "linked_thread_id": "t2"}],
        )
        await self.db.remove_thread_links("dc", "t1")
        self.assertEqual(await self.db.get_thread_links("dc", "t1"), [])
        self.assertEqual(await self.db.get_thread_links("st", "t2"), [])

        # Leave bridge: deleted only when the final room leaves
        self.assertFalse(await self.db.leave_bridge("b1", "dc", "r1"))
        self.assertFalse(await self.db.leave_bridge("b1", "dc", "r1b"))
        self.assertTrue(await self.db.leave_bridge("b1", "st", "r2"))
        self.assertEqual(await self.db.get_bridge_rooms("b1"), [])

    async def test_sqlite_transaction_rollback_and_nested(self) -> None:
        with self.assertRaises(RuntimeError):
            async with self.db.transaction():
                await self.db.create_bridge_with_room("b_rb", "dc", "r9")
                raise RuntimeError("boom")
        self.assertEqual(await self.db.get_bridge_rooms("b_rb"), [])

        async with self.db.transaction():
            await self.db.create_bridge_with_room("b_ok", "dc", "r9")
            async with self.db.transaction():
                await self.db.add_room_to_bridge("b_ok", "st", "r10")
        self.assertEqual(len(await self.db.get_bridge_rooms("b_ok")), 2)

    async def test_sqlite_legacy_schema_migration_all_tables(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = f"{tmpdir}/legacy.db"
            conn = await aiosqlite.connect(db_path)
            await conn.executescript(
                """
                CREATE TABLE bridges (id TEXT PRIMARY KEY);
                CREATE TABLE bridge_rooms (
                    bridge_id TEXT NOT NULL,
                    connection_id TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    PRIMARY KEY (bridge_id, connection_id),
                    FOREIGN KEY (bridge_id) REFERENCES bridges(id) ON DELETE CASCADE
                );
                CREATE TABLE message_links (
                    connection_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    bridge_id TEXT NOT NULL,
                    linked_connection_id TEXT NOT NULL,
                    linked_message_id TEXT NOT NULL,
                    PRIMARY KEY (connection_id, message_id, bridge_id, linked_connection_id)
                );
                CREATE TABLE thread_links (
                    bridge_id TEXT NOT NULL,
                    connection_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    linked_connection_id TEXT NOT NULL,
                    linked_thread_id TEXT NOT NULL,
                    PRIMARY KEY (connection_id, thread_id, linked_connection_id)
                );
                INSERT INTO bridges (id) VALUES ('leg');
                INSERT INTO bridge_rooms VALUES ('leg', 'dc', 'r1');
                INSERT INTO message_links VALUES ('dc', 'm1', 'leg', 'st', 'm2');
                INSERT INTO thread_links VALUES ('leg', 'dc', 't1', 'st', 't2');
                """
            )
            await conn.commit()
            await conn.close()

            backend = SQLiteBackend(db_path)
            db = Database(backend)
            await db.connect()
            try:
                self.assertEqual(
                    await backend._table_pk_columns("bridge_rooms"),
                    ["bridge_id", "connection_id", "room_id"],
                )
                self.assertEqual(
                    await backend._table_pk_columns("message_links"),
                    [
                        "connection_id",
                        "message_id",
                        "bridge_id",
                        "linked_connection_id",
                        "linked_message_id",
                    ],
                )
                self.assertEqual(
                    await backend._table_pk_columns("thread_links"),
                    ["connection_id", "thread_id", "linked_connection_id", "linked_thread_id"],
                )
                # Existing rows preserved and new multi-room-per-connection inserts allowed
                await db.add_room_to_bridge("leg", "dc", "r2")
                self.assertEqual(set(await db.get_room_ids("leg", "dc")), {"r1", "r2"})
            finally:
                await db.close()

    async def test_postgres_backend_sql_helpers_migration_and_retries(self) -> None:
        db = Database.from_config(postgres_dsn="postgres://user:pass@localhost/swald")
        self.assertIsInstance(db.backend, PostgresBackend)
        pg = db.backend

        self.assertEqual(
            pg.insert_ignore("bridge_rooms", ["bridge_id", "connection_id"], ("b1", "dc")),
            "INSERT INTO bridge_rooms (bridge_id, connection_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        self.assertEqual(
            pg.upsert(
                "t",
                ["a", "b"],
                (1, 2),
                ["a"],
                ["b"],
            ),
            "INSERT INTO t (a, b) VALUES ($1, $2) ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b",
        )

        # Fake asyncpg pool testing _migrate, execute retry, and transaction context
        pool = MagicMock()
        pool.execute = AsyncMock()
        pool.fetchrow = AsyncMock(return_value=("ok",))
        pool.fetch = AsyncMock(
            side_effect=[
                [("bridge_id",), ("connection_id",)],  # bridge_rooms legacy PK
                [("connection_id",), ("message_id",), ("bridge_id",), ("linked_connection_id",), ("linked_message_id",)],
                [("connection_id",), ("thread_id",), ("linked_connection_id",), ("linked_thread_id",)],
            ]
        )
        pool.close = AsyncMock()
        pg.db = pool
        await pg._migrate()
        alter_calls = [c.args[0] for c in pool.execute.await_args_list if "ALTER TABLE bridge_rooms" in c.args[0]]
        self.assertEqual(len(alter_calls), 2)

        # Transient error triggers reconnect & succeeds on second attempt
        pool.execute.reset_mock()
        pool.execute.side_effect = [OSError("lost"), "OK"]
        pg._reconnect = AsyncMock()
        res = await pg.execute("SELECT $1", (1,))
        self.assertEqual(res, "OK")
        pg._reconnect.assert_awaited_once()
