"""诊断包下载演练测试：Range、断流接续、校验中止、并发停读与资源清理。

运行：python -m unittest tests.test_download -v
"""
import http.client
import os
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone

_TMP = tempfile.mkdtemp(prefix="gray-dl-test-")
# 复用 tests/test_gray.py 启动的单例应答服务端口，避免模块导入顺序导致
# 环境变量与已启动服务的实际监听端口不一致（服务进程内只启动一次）
os.environ.setdefault("GRAY_STABLE_PORT", "18181")
os.environ.setdefault("GRAY_CANDIDATE_PORT", "18182")
os.environ["GRAY_DB_PATH"] = os.path.join(_TMP, "download.db")
os.environ["GRAY_SPOOL_DIR"] = os.path.join(_TMP, "spool")

STABLE_PORT = int(os.environ["GRAY_STABLE_PORT"])
CANDIDATE_PORT = int(os.environ["GRAY_CANDIDATE_PORT"])

from werkzeug.serving import make_server  # noqa: E402

from app import create_app, download, downloadconfig as dc, services  # noqa: E402
from app.db import connect  # noqa: E402
from app.gateway import (  # noqa: E402
    get_sample,
    parse_range,
    sample_etag,
    start_answer_services,
)
from app.timeutil import minute_key  # noqa: E402

UTC = timezone.utc
SAMPLE_SIZE = dc.sample_size()
HTTP_PORT = 18590


def _ramp_active(db_path: str) -> None:
    conn = connect(db_path)
    key = minute_key(datetime(2026, 1, 1, tzinfo=UTC))
    conn.execute(
        "INSERT OR IGNORE INTO minute_metrics VALUES (?,?,?,?)",
        (key, "2026-01-01", 100, 0))
    conn.execute(
        "INSERT OR IGNORE INTO daily_summary VALUES (?,?,?)",
        ("2026-01-01", 100, 0))
    conn.commit()
    state = services.get_state(conn)
    if not state["active"]:
        services.submit_ramp(
            conn, datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 1, tzinfo=UTC), 10000, 500)
    conn.close()


def _set_inactive(db_path: str) -> None:
    conn = connect(db_path)
    conn.execute("UPDATE tier_state SET active=0 WHERE id=1")
    conn.commit()
    conn.close()


class DownloadTestBase(unittest.TestCase):
    server = None
    app = None
    db_path = os.path.join(_TMP, "download-main.db")

    @classmethod
    def setUpClass(cls):
        os.environ["GRAY_DB_PATH"] = cls.db_path
        start_answer_services()
        cls.app = create_app(start_services=True)
        cls.server = make_server("127.0.0.1", HTTP_PORT, cls.app,
                                 threaded=True)
        cls.thread = threading.Thread(target=cls.server.serve_forever,
                                      daemon=True)
        cls.thread.start()
        time.sleep(0.2)
        _ramp_active(cls.db_path)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        dc.reset_for_tests()
        dc.set_stable_variant(0)
        dc.disable_candidate_cut()
        self.orig, self.etag = get_sample("candidate")

    # -- 辅助 --
    def origin_get(self, port, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.request("GET", "/sample.bin", headers=headers or {})
        resp = conn.getresponse()
        try:
            body = resp.read()
        except http.client.IncompleteRead as exc:
            # 候选版按断流位置提前关连接时，客户端会读到不完整响应
            body = exc.partial
        hdrs = {k: v for k, v in resp.getheaders()}
        conn.close()
        return resp.status, hdrs, body

    def gateway_download(self, read_size=65536, stall=0.0, max_bytes=None):
        """经真实 HTTP 下载；stall>0 时每读一段停一下（模拟慢/停读客户端）。"""
        conn = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=40)
        conn.request("GET", "/diagnostic/download")
        resp = conn.getresponse()
        chunks = []
        incomplete = False
        try:
            while True:
                chunk = resp.read(read_size)
                if not chunk:
                    break
                chunks.append(chunk)
                if max_bytes and sum(map(len, chunks)) >= max_bytes:
                    break
                if stall:
                    time.sleep(stall)
        except http.client.IncompleteRead as exc:
            chunks.append(exc.partial)
            incomplete = True
        body = b"".join(chunks)
        result = {
            "status": resp.status,
            "content_length": int(resp.getheader("Content-Length")),
            "etag": resp.getheader("ETag"),
            "primary": resp.getheader("X-Gateway-Primary"),
            "body": body,
            "incomplete": incomplete,
        }
        conn.close()
        return result


class OriginRangeTests(DownloadTestBase):
    def test_full_sample_is_8mib_with_strong_etag(self):
        status, hdrs, body = self.origin_get(STABLE_PORT)
        self.assertEqual(status, 200)
        self.assertEqual(len(body), SAMPLE_SIZE)
        self.assertEqual(int(hdrs["Content-Length"]), SAMPLE_SIZE)
        self.assertTrue(hdrs["ETag"].startswith('"'))
        self.assertNotIn("W/", hdrs["ETag"])
        self.assertEqual(hdrs["Accept-Ranges"], "bytes")

    def test_two_origins_serve_identical_default_sample(self):
        _, h_s, b_s = self.origin_get(STABLE_PORT)
        _, h_c, b_c = self.origin_get(CANDIDATE_PORT)
        self.assertEqual(b_s, b_c)
        self.assertEqual(h_s["ETag"], h_c["ETag"])

    def test_range_request_returns_206_with_content_range(self):
        status, hdrs, body = self.origin_get(CANDIDATE_PORT, {"Range": "bytes=100-199"})
        self.assertEqual(status, 206)
        self.assertEqual(len(body), 100)
        self.assertEqual(hdrs["Content-Range"], f"bytes 100-199/{SAMPLE_SIZE}")
        self.assertEqual(body, self.orig[100:200])

    def test_open_ended_and_suffix_ranges(self):
        status, hdrs, body = self.origin_get(CANDIDATE_PORT, {"Range": "bytes=1000-"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.orig[1000:])
        status, hdrs, body = self.origin_get(CANDIDATE_PORT, {"Range": "bytes=-8"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.orig[-8:])
        self.assertEqual(hdrs["Content-Range"],
                         f"bytes {SAMPLE_SIZE - 8}-{SAMPLE_SIZE - 1}/{SAMPLE_SIZE}")

    def test_unsatisfiable_range_returns_416(self):
        status, hdrs, body = self.origin_get(
            CANDIDATE_PORT, {"Range": f"bytes={SAMPLE_SIZE}-"})
        self.assertEqual(status, 416)
        self.assertEqual(hdrs["Content-Range"], f"bytes */{SAMPLE_SIZE}")

    def test_parse_range_helper(self):
        self.assertEqual(parse_range("bytes=0-99", SAMPLE_SIZE), (0, 99))
        self.assertEqual(parse_range("bytes=100-", SAMPLE_SIZE),
                         (100, SAMPLE_SIZE - 1))
        self.assertIsNone(parse_range("bytes=0-1,2-3", SAMPLE_SIZE))
        self.assertIsNone(parse_range("bytes=abc", SAMPLE_SIZE))
        self.assertIsNone(parse_range(f"bytes={SAMPLE_SIZE}-", SAMPLE_SIZE))

    def test_etag_changes_with_variant_but_length_stays(self):
        from app.gateway import _build_sample
        self.assertEqual(sample_etag(0), sample_etag(0))
        self.assertNotEqual(sample_etag(0), sample_etag(1))
        self.assertEqual(len(_build_sample(0)), len(_build_sample(1)))
        self.assertNotEqual(_build_sample(0), _build_sample(1))


class CandidateCutTests(DownloadTestBase):
    def test_candidate_declares_full_length_but_sends_only_cut_bytes(self):
        dc.set_candidate_cut(12345)
        status, hdrs, body = self.origin_get(CANDIDATE_PORT)
        self.assertEqual(int(hdrs["Content-Length"]), SAMPLE_SIZE)
        self.assertEqual(len(body), 12345)
        self.assertEqual(body, self.orig[:12345])

    def test_cut_at_zero_sends_nothing(self):
        dc.set_candidate_cut(0)
        status, hdrs, body = self.origin_get(CANDIDATE_PORT)
        self.assertEqual(status, 200)
        self.assertEqual(int(hdrs["Content-Length"]), SAMPLE_SIZE)
        self.assertEqual(body, b"")

    def test_candidate_range_also_respects_cut(self):
        dc.set_candidate_cut(200)
        status, hdrs, body = self.origin_get(
            CANDIDATE_PORT, {"Range": "bytes=100-299"})
        self.assertEqual(status, 206)
        # 声明完整区间长度，但在断流位置 200 处提前结束（实发 100 字节）
        self.assertEqual(int(hdrs["Content-Length"]), 200)
        self.assertEqual(body, self.orig[100:200])


class GatewayFailoverTests(DownloadTestBase):
    def test_happy_path_candidate_full_no_failover(self):
        result = self.gateway_download()
        self.assertEqual(result["body"], self.orig)
        snap = download.registry.latest()
        self.assertEqual(snap.state, "complete")
        self.assertIsNone(snap.resume_offset)
        self.assertEqual(snap.fetches, {"stable": 0, "candidate": 1})
        self.assertEqual(result["primary"], "candidate")

    def test_cut_triggers_same_response_failover_byte_exact(self):
        for cut in (0, 1, 70000, 1048576, SAMPLE_SIZE - 1):
            dc.set_candidate_cut(cut)
            result = self.gateway_download()
            snap = download.registry.latest()
            self.assertEqual(result["body"], self.orig, f"cut={cut} bytes differ")
            self.assertEqual(len(result["body"]), SAMPLE_SIZE)
            self.assertEqual(snap.state, "complete")
            self.assertEqual(snap.resume_offset, cut)
            self.assertEqual(snap.fetches, {"stable": 1, "candidate": 1})
            # 不重不漏：接续点两侧都对得上原件
            self.assertEqual(result["body"][:cut], self.orig[:cut])
            self.assertEqual(result["body"][cut:], self.orig[cut:])

    def test_failover_uses_range_206_for_nonzero_offset(self):
        dc.set_candidate_cut(2_000_000)
        self.gateway_download()
        stats = dc.get_stats()
        self.assertEqual(stats["candidate"]["full_requests"], 1)
        self.assertEqual(stats["stable"]["range_requests"], 1)
        self.assertEqual(stats["stable"]["full_requests"], 0)

    def test_etag_mismatch_aborts_and_browser_sees_short_body(self):
        dc.set_candidate_cut(1_000_000)
        dc.swap_stable_sample()  # 等长但 ETag 不同
        result = self.gateway_download()
        snap = download.registry.latest()
        self.assertEqual(snap.state, "aborted")
        self.assertIn("ETag", snap.error)
        # 声明总长 8MiB，实际只发出候选版那 1MiB -> 浏览器识别不完整
        self.assertEqual(result["content_length"], SAMPLE_SIZE)
        self.assertEqual(len(result["body"]), 1_000_000)
        self.assertEqual(result["body"], self.orig[:1_000_000])
        self.assertTrue(result["incomplete"] or
                        len(result["body"]) < result["content_length"])

    def test_inactive_tier_uses_stable_only(self):
        _set_inactive(self.db_path)
        try:
            result = self.gateway_download()
            snap = download.registry.latest()
            self.assertEqual(result["body"], self.orig)
            self.assertEqual(snap.primary, "stable")
            self.assertEqual(snap.fetches["candidate"], 0)
            self.assertGreaterEqual(snap.fetches["stable"], 1)
        finally:
            _ramp_active(self.db_path)

    def test_page_records_body_fetch_counts_and_resume_offset(self):
        dc.set_candidate_cut(555_555)
        self.gateway_download()
        client = self.app.test_client()
        page = client.get("/").get_data(as_text=True)
        self.assertIn("555555", page)  # 接续偏移
        stats = dc.get_stats()
        self.assertEqual(stats["candidate"]["body_requests"], 1)
        self.assertEqual(stats["stable"]["body_requests"], 1)


class ConcurrencyAndResourceTests(DownloadTestBase):
    def test_stalled_download_does_not_block_another(self):
        # A 读到 256KiB 后停住；B 在 A 停读期间必须完整完成
        result_a = {}

        def client_a():
            conn = http.client.HTTPConnection("127.0.0.1", HTTP_PORT,
                                              timeout=40)
            conn.request("GET", "/diagnostic/download")
            resp = conn.getresponse()
            got = bytearray()
            for _ in range(4):
                got.extend(resp.read(65536))
            time.sleep(6)
            try:
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    got.extend(chunk)
            except http.client.IncompleteRead as exc:
                got.extend(exc.partial)
            result_a["bytes"] = len(got)
            conn.close()

        result_b = {}

        def client_b():
            time.sleep(1.0)
            t0 = time.time()
            r = self.gateway_download()
            result_b["bytes"] = len(r["body"])
            result_b["ok"] = r["body"] == self.orig
            result_b["elapsed"] = time.time() - t0

        ta = threading.Thread(target=client_a)
        tb = threading.Thread(target=client_b)
        ta.start()
        tb.start()
        tb.join(45)
        ta.join(45)
        self.assertEqual(result_a.get("bytes"), SAMPLE_SIZE)
        self.assertEqual(result_b.get("bytes"), SAMPLE_SIZE)
        self.assertTrue(result_b.get("ok"))
        self.assertLess(result_b.get("elapsed", 99), 5)
        # 每源站同时最多一条取正文连接
        for slot in download.slot_snapshot().values():
            self.assertLessEqual(slot["peak"], 1)

    def test_slow_client_reconnects_with_range_and_completes(self):
        # 极慢读取必然触发高水位背压：断开上游、Range 重连
        result = self.gateway_download(read_size=32768, stall=0.1)
        self.assertEqual(result["body"], self.orig)
        snap = download.registry.latest()
        self.assertEqual(snap.state, "complete")
        self.assertGreaterEqual(snap.fetches["candidate"], 3)
        self.assertGreaterEqual(
            dc.get_stats()["candidate"]["range_requests"], 1)

    def test_disk_budget_never_exceeds_16mib(self):
        self.assertLessEqual(download.disk_budget.peak,
                             16 * 1024 * 1024)

    def test_spool_memory_capped_at_64kib(self):
        event = threading.Event()
        spool = download.SpooledFile(
            tempfile.mkdtemp(dir=_TMP), download.disk_budget, event)
        try:
            spool.offer(b"x" * download.MEM_LIMIT)
            self.assertIsNone(spool._write_f)
            self.assertEqual(len(spool._mem), download.MEM_LIMIT)
            spool.offer(b"y")  # 越过 64KiB -> 溢写临时盘
            self.assertIsNotNone(spool._write_f)
            self.assertEqual(len(spool._mem), 0)
            spool.offer(b"z" * 100_000)
            self.assertEqual(len(spool._mem), 0)
        finally:
            spool.close()
        self.assertEqual(download.disk_budget.used, 0)

    def test_disconnect_cleans_temp_data(self):
        spool_dir = download.default_spool_dir()
        conn = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=10)
        conn.request("GET", "/diagnostic/download")
        resp = conn.getresponse()
        resp.read(100_000)
        conn.close()
        deadline = time.time() + 15
        while time.time() < deadline:
            if not [f for f in os.listdir(spool_dir)
                    if f.startswith("gray-dl-")]:
                break
            time.sleep(0.5)
        leftovers = [f for f in os.listdir(spool_dir)
                     if f.startswith("gray-dl-")]
        self.assertEqual(leftovers, [])
        self.assertEqual(download.disk_budget.used, 0)
        snap = download.registry.latest()
        self.assertEqual(snap.state, "client_gone")
        self.assertIsNone(snap.temp_path)


class ConfigEndpointTests(DownloadTestBase):
    def test_set_and_clear_cut_via_http(self):
        client = self.app.test_client()
        client.post("/diagnostic/cut", data={"cut_offset": "123456"})
        self.assertEqual(dc.candidate_cut(), 123456)
        client.post("/diagnostic/cut", data={"cut_offset": ""})
        self.assertEqual(dc.candidate_cut(), SAMPLE_SIZE)

    def test_swap_stable_is_equal_length_different_etag(self):
        client = self.app.test_client()
        before = sample_etag(dc.stable_variant())
        client.post("/diagnostic/swap-stable")
        after = sample_etag(dc.stable_variant())
        self.assertNotEqual(before, after)
        from app.gateway import _build_sample
        self.assertEqual(len(_build_sample(0)), len(_build_sample(1)))

    def test_invalid_cut_rejected(self):
        with self.assertRaises(ValueError):
            dc.set_candidate_cut(SAMPLE_SIZE + 1)
        with self.assertRaises(ValueError):
            dc.set_candidate_cut(-1)

    def test_reset_stats(self):
        self.gateway_download()
        self.assertGreater(
            dc.get_stats()["candidate"]["body_requests"], 0)
        dc.reset_stats()
        self.assertEqual(
            dc.get_stats()["candidate"]["body_requests"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
