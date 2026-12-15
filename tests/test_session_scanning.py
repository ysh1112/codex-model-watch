import ctypes
import ctypes.util
import io
import json
import os
import sys
import tempfile
import types
import unittest
from unittest import mock

import codex_model_watch as watch


def zstd_compress(data):
    library_name = ctypes.util.find_library("zstd")
    if not library_name:
        raise unittest.SkipTest("libzstd is not installed")
    lib = ctypes.CDLL(library_name)
    lib.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
    lib.ZSTD_compressBound.restype = ctypes.c_size_t
    lib.ZSTD_compress.argtypes = [
        ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int
    ]
    lib.ZSTD_compress.restype = ctypes.c_size_t
    lib.ZSTD_isError.argtypes = [ctypes.c_size_t]
    lib.ZSTD_isError.restype = ctypes.c_uint
    lib.ZSTD_getErrorName.argtypes = [ctypes.c_size_t]
    lib.ZSTD_getErrorName.restype = ctypes.c_char_p

    source = ctypes.create_string_buffer(data)
    capacity = lib.ZSTD_compressBound(len(data))
    destination = ctypes.create_string_buffer(capacity)
    result = lib.ZSTD_compress(destination, capacity, source, len(data), 1)
    if lib.ZSTD_isError(result):
        raise RuntimeError(lib.ZSTD_getErrorName(result).decode("utf-8"))
    return destination.raw[:result]


def turn_event(turn_id, model):
    return json.dumps({
        "timestamp": "2026-10-01T00:00:00.000Z",
        "type": "turn_context",
        "payload": {"turn_id": turn_id, "model": model, "cwd": "/tmp/project"},
    }).encode("utf-8") + b"\n"


class StdlibZstdCompatibilityTests(unittest.TestCase):
    def test_uses_compression_zstd_open_api(self):
        compressed_content = turn_event("stdlib-turn", "stdlib-model")
        zstd_module = types.ModuleType("compression.zstd")
        zstd_module.open = mock.Mock(
            side_effect=lambda source, mode: io.BytesIO(compressed_content)
        )
        compression_module = types.ModuleType("compression")
        compression_module.__path__ = []
        compression_module.zstd = zstd_module

        with tempfile.NamedTemporaryFile() as compressed_file:
            with mock.patch.dict(sys.modules, {
                "compression": compression_module,
                "compression.zstd": zstd_module,
            }):
                with mock.patch.object(
                    watch.ctypes.util, "find_library",
                    side_effect=AssertionError("stdlib decoder should be used"),
                ):
                    self.assertEqual(
                        list(watch._iter_zstd_lines(compressed_file.name)),
                        [compressed_content.decode("utf-8").rstrip("\n")],
                    )

        zstd_module.open.assert_called_once()


@unittest.skipUnless(ctypes.util.find_library("zstd"), "libzstd is not installed")
class SessionScanningTests(unittest.TestCase):
    def test_scans_full_history_from_active_and_archived_compressed_logs(self):
        with tempfile.TemporaryDirectory() as codex_home:
            active_dir = os.path.join(codex_home, "sessions", "2026", "10", "01")
            archived_dir = os.path.join(codex_home, "archived_sessions", "2026", "09")
            os.makedirs(active_dir)
            os.makedirs(archived_dir)
            active_path = os.path.join(active_dir, "active.jsonl.zst")
            plain_path = os.path.join(active_dir, "plain.jsonl")
            archived_path = os.path.join(archived_dir, "archived.jsonl.zst")

            with open(active_path, "wb") as active_file:
                active_file.write(zstd_compress(turn_event("active-turn", "model-active")))
            with open(plain_path, "wb") as plain_file:
                plain_file.write(turn_event("plain-turn", "model-plain"))
            with open(archived_path, "wb") as archived_file:
                archived_file.write(zstd_compress(turn_event("archived-turn", "model-archived")))
            os.utime(active_path, (1, 1))
            os.utime(plain_path, (1, 1))
            os.utime(archived_path, (1, 1))

            conn = watch.db_connect(os.path.join(codex_home, "state.db"))
            result = watch.scan_sessions(conn, codex_home, 0)
            self.assertEqual(result["files"], 3)
            turns = conn.execute("SELECT served FROM turns ORDER BY served").fetchall()
            self.assertEqual(
                [row["served"] for row in turns],
                ["model-active", "model-archived", "model-plain"],
            )

            result = watch.scan_sessions(conn, codex_home, 0)
            self.assertEqual(result["files"], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM turns").fetchone()[0], 3)

            with open(active_path, "wb") as active_file:
                active_file.write(zstd_compress(turn_event("active-turn", "model-updated")))
            os.utime(active_path, (2, 2))
            result = watch.scan_sessions(conn, codex_home, 0)
            self.assertEqual(result["files"], 1)
            self.assertEqual(
                conn.execute("SELECT served FROM turns WHERE turn_id='active-turn'").fetchone()[0],
                "model-updated",
            )
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM turns").fetchone()[0], 3)
            conn.close()


if __name__ == "__main__":
    unittest.main()
