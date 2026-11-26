"""两个本地应答服务 + 网关分流 / 诊断包源站能力。

- stable/candidate 各是一个真实的本地 HTTP 服务（独立端口、独立线程），
  页面上的“试请求”由网关按当前已提交的分流比例转发到其中之一。
- 档位回退（active=0）后比例视为 0，新请求只走稳定版，直到重新升档。
- 两个应答服务都提供 GET /sample.bin 的 8 MiB 样例下载，支持 HTTP Range：
    * 普通 200 与 206 Partial Content，带强 ETag、Accept-Ranges: bytes；
    * 候选版按 downloadconfig 的“断流位置”提前断连（声明完整长度但少发字节），
      用于演练网关在同一下载响应里向稳定版续发；
    * 稳定版可换等长样例（长度不变、内容与强 ETag 变化），用于演练校验失败。
"""
from __future__ import annotations

import json
import os
import random
import threading
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request as urlrequest

from . import downloadconfig as dc

STABLE_VERSION = "stable-v1"
CANDIDATE_VERSION = "candidate-v2"
DEFAULT_STABLE_PORT = 18081
DEFAULT_CANDIDATE_PORT = 18082

SAMPLE_PATH = "/sample.bin"
# 每次写 socket 的块大小；足够小，断流与背压演练更确定
_SAMPLE_CHUNK = 32 * 1024

_servers: dict[str, ThreadingHTTPServer] = {}
_lock = threading.Lock()
_sample_cache: dict[int, bytes] = {}
_sample_cache_lock = threading.Lock()


# ---------------------------------------------------------------- 样例内容
def _build_sample(variant: int) -> bytes:
    """生成确定性的 8 MiB 样例：同编号内容逐字节一致，不同编号内容不同。

    两个源站默认都是第 0 份（同一份诊断包，内容与强 ETag 完全一致）；
    稳定版“换等长样例”后编号不同，长度不变但内容/ETag 改变，用于演练校验失败。
    用带种子的线性同余生成器逐块产出，启动与换样都很快，不依赖随机模块状态。
    """
    with _sample_cache_lock:
        cached = _sample_cache.get(variant)
    if cached is not None:
        return cached
    seed = int.from_bytes(
        sha256(f"diagnostic-sample-variant-{variant}".encode()).digest()[:8],
        "big")
    state = seed or 1
    out = bytearray(dc.sample_size())
    for i in range(0, len(out), 4096):
        block = bytearray(4096)
        for j in range(0, 4096, 8):
            # 64 位 LCG（Knuth 常数），输出低 8 字节
            state = (state * 6364136223846793005 + 1442695) & 0xFFFFFFFFFFFFFFFF
            block[j:j + 8] = state.to_bytes(8, "little")
        out[i:i + 4096] = block
    payload = bytes(out)
    with _sample_cache_lock:
        _sample_cache.setdefault(variant, payload)
    return payload


def sample_etag(variant: int) -> str:
    """样例的强 ETag（带引号的不透明标记），同编号恒定，换编号即变。"""
    digest = sha256(
        f"diagnostic-sample:{variant}:{dc.sample_size()}".encode()
    ).hexdigest()[:27]
    return f'"{digest}"'


def get_sample(origin: str) -> tuple[bytes, str]:
    variant = (dc.candidate_variant() if origin == "candidate"
               else dc.stable_variant())
    return _build_sample(variant), sample_etag(variant)


# ---------------------------------------------------------------- Range 解析
def parse_range(header_value: str, size: int) -> tuple[int, int] | None:
    """解析 bytes=start-end 形式的单个区间，非法或越界返回 None（对应 416）。"""
    if not header_value:
        return None
    prefix = "bytes="
    if not header_value.startswith(prefix) or "," in header_value:
        return None  # 只支持单个区间
    spec = header_value[len(prefix):].strip()
    if "-" not in spec:
        return None
    start_text, end_text = spec.split("-", 1)
    try:
        if start_text == "":
            # bytes=-N：最后 N 字节
            suffix = int(end_text)
            if suffix <= 0:
                return None
            start = max(0, size - suffix)
            end = size - 1
        elif end_text == "":
            start = int(start_text)
            end = size - 1
        else:
            start, end = int(start_text), int(end_text)
    except ValueError:
        return None
    if start < 0 or end < start or start >= size:
        return None
    return start, min(end, size - 1)


def _make_handler(origin: str, version: str, label: str):
    class AnswerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def setup(self):
            super().setup()
            # 本地源站一律短连接：每个响应后关闭，避免 keep-alive 空闲回收与
            # 网关“边收边发、按断流位置主动断连”的语义互相干扰
            self.close_connection = True

        def do_GET(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == SAMPLE_PATH:
                self._serve_sample()
            else:
                self._serve_answer()

        def _serve_answer(self):
            body = json.dumps({
                "service": label,
                "version": version,
                "path": self.path,
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self._close_headers()
            self.wfile.write(body)

        def _serve_sample(self):
            data, etag = get_sample(origin)
            total = len(data)
            rng = parse_range(self.headers.get("Range"), total)
            if self.headers.get("Range") and rng is None:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{total}")
                self.send_header("Content-Length", "0")
                self._close_headers()
                return

            if rng is None:
                start, end = 0, total - 1
                status, kind = 200, "full"
            else:
                start, end = rng
                status, kind = 206, "range"

            length = end - start + 1
            # 候选版断流：声明完整长度，但只发送到断流位置即断开。
            cut = dc.candidate_cut() if origin == "candidate" else total
            send_end = min(end, cut - 1)
            will_truncate = send_end < end

            self.send_response(status)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", etag)
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="diagnostic-{origin}.bin"')
            if status == 206:
                self.send_header("Content-Range",
                                 f"bytes {start}-{end}/{total}")
            # 即使要断流也声明完整长度：读取方靠 EOF 识别“少发了”
            self.send_header("Content-Length", str(length))
            self._close_headers()

            # 注意：连接的在用/峰值计数由网关侧 OriginSlot 统一维护，
            # 这里只登记“实际取正文的请求数/字节数”这一业务统计
            sent = 0
            try:
                pos = start
                while pos <= send_end:
                    chunk = data[pos:min(pos + _SAMPLE_CHUNK, send_end + 1)]
                    self.wfile.write(chunk)
                    sent += len(chunk)
                    pos += len(chunk)
                # 取正文的应答完成登记（断流时只登记实际发出的字节）
                dc.record_body_fetch(origin, kind, sent)
            except (BrokenPipeError, ConnectionResetError, OSError):
                # 读取方先断开（例如网关停读）：按实际发出登记
                dc.record_body_fetch(origin, kind, sent)
                self.close_connection = True
                return

            if will_truncate:
                # 模拟候选版断流：立刻关闭底层连接，使读取方收到 EOF
                self.close_connection = True
                try:
                    self.wfile.flush()
                except OSError:
                    pass

        def _close_headers(self):
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()

        def log_message(self, *args):  # 静默，避免污染页面日志
            return

    return AnswerHandler


def start_answer_services() -> dict:
    """启动两个本地应答服务（进程内只启动一次，测试/重建 app 时复用）。"""
    with _lock:
        if _servers:
            return service_endpoints()
        stable_port = int(os.environ.get("GRAY_STABLE_PORT", DEFAULT_STABLE_PORT))
        candidate_port = int(os.environ.get("GRAY_CANDIDATE_PORT",
                                            DEFAULT_CANDIDATE_PORT))
        stable = ThreadingHTTPServer(("127.0.0.1", stable_port),
                                     _make_handler("stable", STABLE_VERSION,
                                                   "stable"))
        candidate = ThreadingHTTPServer(("127.0.0.1", candidate_port),
                                        _make_handler("candidate",
                                                      CANDIDATE_VERSION,
                                                      "candidate"))
        threading.Thread(target=stable.serve_forever, daemon=True,
                         name="stable-answer").start()
        threading.Thread(target=candidate.serve_forever, daemon=True,
                         name="candidate-answer").start()
        _servers["stable"] = stable
        _servers["candidate"] = candidate
        return service_endpoints()


def service_endpoints() -> dict:
    if not _servers:
        stable_port = int(os.environ.get("GRAY_STABLE_PORT", DEFAULT_STABLE_PORT))
        candidate_port = int(os.environ.get("GRAY_CANDIDATE_PORT",
                                            DEFAULT_CANDIDATE_PORT))
        return {
            "stable": f"http://127.0.0.1:{stable_port}",
            "candidate": f"http://127.0.0.1:{candidate_port}",
        }
    return {
        "stable": f"http://127.0.0.1:{_servers['stable'].server_address[1]}",
        "candidate": f"http://127.0.0.1:{_servers['candidate'].server_address[1]}",
    }


def choose_target(active: bool, ratio_bp: int | None,
                  rng: random.Random | None = None) -> str:
    """按已提交比例选目标：active=0 时必走 stable。"""
    if not active or not ratio_bp:
        return "stable"
    roll = (rng or random).randint(1, 10000)
    return "candidate" if roll <= ratio_bp else "stable"


def trial_request(active: bool, ratio_bp: int | None,
                  rng: random.Random | None = None) -> dict:
    target = choose_target(active, ratio_bp, rng)
    url = service_endpoints()[target] + "/answer"
    with urlrequest.urlopen(url, timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    payload["target"] = target
    payload["active"] = bool(active)
    payload["applied_ratio_bp"] = ratio_bp if active else 0
    return payload
