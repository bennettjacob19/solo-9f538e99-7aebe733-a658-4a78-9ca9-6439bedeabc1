"""网关诊断包下载：按档选源、边收边发、断流同响应接续。

核心约束与对应实现：

1. 网关按当前档选择首个源站（升档期候选版优先，回退/未升档走稳定版），
   边收边发，不整包缓冲。
2. 候选版断流（声明长度内提前 EOF/断连）后，若稳定版对同一文件的强 ETag 与
   文件总长都与原件一致，则在同一下载响应里从缺失偏移用 Range 续发，
   字节不重不漏；任一校验不符立即中止，浏览器凭 Content-Length 识别下载不完整。
3. 每个源站同时最多一条“取正文”的连接：每源站一个容量为 1 的信号量。
4. 一笔下载停读（浏览器不读）导致缓冲到达高水位时，网关断开当前上游连接、
   释放源站信号量，等客户端腾出空间后再用 Range 从断点重连；因此另一笔下载
   不会被停读的那笔堵住源站，可以完成。
5. 每笔下载正文在内存中最多保留 64 KiB（SpooledFile 内存上限），超出溢写到
   临时盘；两笔共用的临时盘总量上限 16 MiB（DiskBudget）。
6. 下载结束或浏览器断开后，该笔的临时文件与信号量等资源全部清理。
"""
from __future__ import annotations

import http.client
import os
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from urllib.parse import urlsplit

from . import downloadconfig as dc
from .gateway import service_endpoints

# ---- 资源上限 ---------------------------------------------------------------
MEM_LIMIT = 64 * 1024            # 每笔下载在内存中最多保留 64 KiB 正文
GLOBAL_DISK_LIMIT = 16 * 1024 * 1024  # 两笔共用最多 16 MiB 临时盘
# 停读背压：缓冲超过高水位就断开上游，降到低水位再重连
HIGH_WATERMARK = 1 * 1024 * 1024
LOW_WATERMARK = 256 * 1024
READ_CHUNK = 32 * 1024
# 上游读超时取较短值：浏览器断开后，阻塞在 resp.read() 上的泵线程
# 最多经过这么久就能醒来并检查取消标志、释放连接与临时数据
UPSTREAM_TIMEOUT = 2.0
HISTORY_LIMIT = 20


def default_spool_dir() -> str:
    return os.environ.get(
        "GRAY_SPOOL_DIR",
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                     "data", "spool"))


class DownloadError(Exception):
    """下载会话错误（中止下载，浏览器识别为不完整）。"""


class UpstreamValidationError(DownloadError):
    """续发前强 ETag / 文件总长 / Range 校验失败。"""


# ---- 全局临时盘预算 ---------------------------------------------------------
class DiskBudget:
    """所有下载会话共用的临时盘字节预算（默认 16 MiB）。"""

    def __init__(self, limit: int = GLOBAL_DISK_LIMIT):
        self.limit = limit
        self.used = 0
        self.peak = 0
        self._cond = threading.Condition()

    def try_acquire(self, n: int) -> bool:
        with self._cond:
            if self.used + n > self.limit:
                return False
            self.used += n
            if self.used > self.peak:
                self.peak = self.used
            return True

    def release(self, n: int) -> None:
        with self._cond:
            self.used = max(0, self.used - n)
            self._cond.notify_all()

    def available(self) -> int:
        with self._cond:
            return self.limit - self.used

    def wait_for(self, n: int, cancel: threading.Event) -> bool:
        with self._cond:
            while self.used + n > self.limit:
                if cancel.wait(0.5):
                    return False
            self.used += n
            if self.used > self.peak:
                self.peak = self.used
            return True


disk_budget = DiskBudget()


# ---- 每笔下载的溢写缓冲 -----------------------------------------------------
class SpooledFile:
    """先内存后临时盘的字节缓冲，单生产者（泵线程）写、单消费者（响应生成器）读。

    - 累计写入不超过 MEM_LIMIT 时只留在内存；超过才创建临时文件并把内存内容
      倒进去，因此每笔在内存中的正文严格不超过 64 KiB。
    - 临时盘字节向全局 DiskBudget 申请，close 时全额归还并删除临时文件。
    """

    def __init__(self, spool_dir: str, budget: DiskBudget,
                 cancel: threading.Event):
        self._dir = spool_dir
        self._budget = budget
        self._cancel = cancel
        self._cond = threading.Condition()
        self._mem = bytearray()
        self._write_f = None
        self._read_f = None
        self._path: str | None = None
        self._written = 0
        self._read_pos = 0
        self._disk_used = 0
        self.complete = False
        self.error: str | None = None
        self.closed = False

    # -- 缓冲状态 --
    @property
    def path(self) -> str | None:
        return self._path

    @property
    def disk_used(self) -> int:
        return self._disk_used

    def buffered(self) -> int:
        with self._cond:
            return self._written - self._read_pos

    def _buffered_locked(self) -> int:
        return self._written - self._read_pos

    def can_accept(self, n: int) -> bool:
        """非阻塞判断能否再写入 n 字节（只查询，不占用预算）。"""
        with self._cond:
            if self.closed or self.complete or self.error:
                return False
            new_total = self._written + n
            need_disk = max(0, new_total - MEM_LIMIT) - self._disk_used
            return need_disk <= 0 or self._budget.available() >= need_disk

    # -- 生产者 --
    def offer(self, data: bytes) -> bool:
        """写入一段数据；缓冲已终结返回 False。预算不足时阻塞等待（可被取消）。"""
        n = len(data)
        if n == 0:
            return True
        with self._cond:
            if self.closed or self.complete or self.error:
                return False
            new_total = self._written + n
            need_disk = max(0, new_total - MEM_LIMIT) - self._disk_used
            if need_disk > 0:
                self._cond.release()
                try:
                    ok = self._budget.wait_for(need_disk, self._cancel)
                finally:
                    self._cond.acquire()
                if not ok:
                    return False
                self._disk_used += need_disk
            if self._write_f is None and new_total > MEM_LIMIT:
                self._rollover_locked()
            if self._write_f is not None:
                self._write_f.write(data)
                # 立即刷到内核：独立读句柄不共享 Python 用户态缓冲区
                self._write_f.flush()
            else:
                self._mem.extend(data)
            self._written += n
            self._cond.notify_all()
            return True

    def _rollover_locked(self) -> None:
        os.makedirs(self._dir, exist_ok=True)
        tf = tempfile.NamedTemporaryFile(
            prefix="gray-dl-", suffix=".part", dir=self._dir, delete=False)
        tf.write(bytes(self._mem))
        tf.flush()
        self._write_f = tf
        # 读侧独立句柄：与写句柄各有各的文件偏移，避免 seek/read 与 write
        # 共享同一个指针而互相破坏（泵线程写、响应线程读是两个线程）。
        # 写句柄是缓冲 I/O，因此每次 offer 后都 flush，读句柄才能看到新字节。
        self._read_f = open(tf.name, "rb")
        self._path = tf.name
        self._mem.clear()

    def mark_complete(self) -> None:
        with self._cond:
            if self._write_f is not None:
                self._write_f.flush()
            self.complete = True
            self._cond.notify_all()

    def fail(self, message: str) -> None:
        with self._cond:
            self.error = message
            self._cond.notify_all()

    # -- 消费者 --
    def read(self, n: int) -> bytes:
        """阻塞读取至多 n 字节；正常结束返回 b""，出错抛 DownloadError。"""
        with self._cond:
            while (self._written - self._read_pos == 0
                   and not self.complete and not self.error
                   and not self._cancel.is_set() and not self.closed):
                self._cond.wait(timeout=0.5)
            if self.error:
                raise DownloadError(self.error)
            if self._cancel.is_set() or self.closed:
                raise DownloadError("浏览器已断开，下载终止")
            available = self._written - self._read_pos
            if available == 0 and self.complete:
                return b""
            take = min(n, available)
            if self._read_f is not None:
                self._read_f.seek(self._read_pos)
                chunk = self._read_f.read(take)
            else:
                chunk = bytes(self._mem[self._read_pos:self._read_pos + take])
            self._read_pos += len(chunk)
            self._cond.notify_all()
            return chunk

    def wait_until_drained(self, cancel: threading.Event) -> None:
        """停读后等客户端把缓冲消费到低水位以下；断开/关闭立即返回。"""
        with self._cond:
            while (self._buffered_locked() > LOW_WATERMARK
                   and not cancel.is_set() and not self.closed):
                self._cond.wait(timeout=0.5)

    def is_finished(self) -> bool:
        """会话已被取消或缓冲已关闭，泵线程应尽快退出。"""
        return self.closed or self._cancel.is_set()

    def close(self) -> None:
        # 临界区里只摘状态与句柄引用；文件关闭/删除、预算归还都在锁外做，
        # 否则泵线程正持有本条件变量时（如停读等待）会与清理互相死等
        with self._cond:
            if self.closed:
                return
            self.closed = True
            self._cond.notify_all()
            wf, rf, path, disk = self._write_f, self._read_f, self._path, self._disk_used
            self._write_f, self._read_f, self._path = None, None, None
            self._mem.clear()
        for f in (wf, rf):
            if f is not None:
                try:
                    f.close()
                except OSError:
                    pass
        if path:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
        if disk:
            self._budget.release(disk)


# ---- 源站连接信号量（每源站同时最多一条取正文连接） ------------------------
class OriginSlot:
    def __init__(self, origin: str):
        self.origin = origin
        self._sem = threading.BoundedSemaphore(1)
        self.active = 0
        self.peak = 0
        self._lock = threading.Lock()

    def acquire(self, cancel: threading.Event) -> bool:
        while not self._sem.acquire(timeout=0.5):
            if cancel.is_set():
                return False
        with self._lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
        dc.fetch_begin(self.origin)
        return True

    def release(self) -> None:
        with self._lock:
            if self.active == 0:
                return
            self.active -= 1
        dc.fetch_end(self.origin)
        try:
            self._sem.release()
        except ValueError:
            pass

    def snapshot(self) -> dict:
        with self._lock:
            return {"active": self.active, "peak": self.peak}


origin_slots = {name: OriginSlot(name) for name in ("stable", "candidate")}


# ---- 上游连接 ---------------------------------------------------------------
@dataclass
class UpstreamResponse:
    conn: http.client.HTTPConnection
    resp: http.client.HTTPResponse
    status: int
    etag: str
    total: int
    range_start: int | None


def _endpoint_host_port(origin: str) -> tuple[str, int]:
    parts = urlsplit(service_endpoints()[origin])
    return parts.hostname, parts.port


def _open_upstream(origin: str, offset: int,
                   cancel: threading.Event) -> UpstreamResponse:
    host, port = _endpoint_host_port(origin)
    conn = http.client.HTTPConnection(host, port, timeout=UPSTREAM_TIMEOUT)
    headers = {"Connection": "close"}
    if offset > 0:
        headers["Range"] = f"bytes={offset}-"
    conn.request("GET", "/sample.bin", headers=headers)
    resp = conn.getresponse()
    if resp.status not in (200, 206):
        body = resp.read(128)
        conn.close()
        raise DownloadError(f"{origin} 应答状态 {resp.status}：{body[:64]!r}")
    etag = resp.getheader("ETag", "")
    # 强 ETag：必须带引号且不能是 W/ 弱标记
    if not etag.startswith('"'):
        conn.close()
        raise UpstreamValidationError(
            f"{origin} 未提供强 ETag（收到 {etag!r}），拒绝续发")
    total, range_start = _length_and_start(resp, offset)
    return UpstreamResponse(conn, resp, resp.status, etag, total, range_start)


def _length_and_start(resp: http.client.HTTPResponse,
                      offset: int) -> tuple[int, int | None]:
    if resp.status == 206:
        content_range = resp.getheader("Content-Range", "")
        try:
            spec, total_text = content_range.split("/", 1)
            start_text, _end = spec.replace("bytes ", "").split("-", 1)
            return int(total_text), int(start_text)
        except (ValueError, AttributeError):
            raise UpstreamValidationError(
                f"206 应答的 Content-Range 非法：{content_range!r}")
    length = resp.getheader("Content-Length")
    if length is None:
        raise UpstreamValidationError("200 应答缺少 Content-Length")
    return int(length), None


class _Lease:
    """一条上游取正文连接的租约，drop 幂等（只关闭/释放一次）。"""

    def __init__(self, origin: str, up: UpstreamResponse):
        self.origin = origin
        self.up = up
        self.released = False

    def drop(self) -> None:
        if self.released:
            return
        self.released = True
        try:
            self.up.conn.close()
        except OSError:
            pass
        origin_slots[self.origin].release()


# ---- 下载会话 ---------------------------------------------------------------
@dataclass
class SessionSnapshot:
    id: str
    started_at: str
    primary: str
    state: str
    total: int | None
    etag: str | None
    resume_offset: int | None
    fetches: dict
    origins_used: list
    bytes_delivered: int
    temp_path: str | None
    disk_used: int
    error: str | None


class DownloadSession:
    # 孤儿会话回收：响应线程被 WSGI 服务器直接丢弃（不调迭代器 close）时，
    # 超过此时长没有消费者续租，就由 reaper 兜底清理临时数据
    IDLE_REAP_SECONDS = 10.0

    def __init__(self, primary: str, secondary: str | None,
                 spool_dir: str | None = None):
        self.id = uuid.uuid4().hex[:12]
        self.started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self.primary = primary
        self.secondary = secondary
        self.cancel_event = threading.Event()
        self.spool = SpooledFile(spool_dir or default_spool_dir(),
                                 disk_budget, self.cancel_event)
        self.headers_ready = threading.Event()
        self.header_error: str | None = None
        self.etag: str | None = None
        self.total: int | None = None
        self.resume_offset: int | None = None
        self.fetches: dict[str, int] = {"stable": 0, "candidate": 0}
        self.origins_used: list[str] = []
        self.bytes_delivered = 0
        self.state = "starting"
        self.error: str | None = None
        self.last_consumed = time.monotonic()
        self.closed = False
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"dl-pump-{self.id}")

    def start(self) -> None:
        self._thread.start()
        registry.watch(self)

    def _is_orphaned(self, now: float) -> bool:
        if self.closed:
            return False
        # 消费者超过空闲阈值没有续租：浏览器断开且 WSGI 层未调 close()
        if now - self.last_consumed > self.IDLE_REAP_SECONDS:
            return True
        # 泵线程已结束且缓冲已被取空：正常完成但响应线程漏调 close() 的兜底
        if not self._thread.is_alive() and self.spool.buffered() == 0:
            return True
        return False

    # -- 泵线程主体 --
    def _run(self) -> None:
        try:
            self._pump_primary()
            self.spool.mark_complete()
            if self.state != "aborted":
                self.state = "complete"
        except DownloadError as exc:
            if self.cancel_event.is_set() or self.spool.closed:
                # 消费者断开触发的收尾，不是源站/校验故障
                self.state = "client_gone"
                self.error = None
                return
            self.state = "aborted"
            self.error = str(exc)
            if not self.headers_ready.is_set():
                self.header_error = str(exc)
                self.headers_ready.set()
            self.spool.fail(str(exc))
        except Exception as exc:  # 防御：任何意外都终结缓冲，避免挂死
            self.state = "aborted"
            self.error = f"网关内部错误：{exc}"
            if not self.headers_ready.is_set():
                self.header_error = self.error
                self.headers_ready.set()
            self.spool.fail(self.error)

    def _pump_primary(self) -> None:
        """从首选源站开始；候选版断流且有备用源站时校验后续发。"""
        up = self._acquire_open(self.primary, 0)
        lease = _Lease(self.primary, up)
        self.fetches[self.primary] += 1
        self.origins_used.append(self.primary)
        try:
            if up.status != 200:
                raise DownloadError(
                    f"{self.primary} 首应答应为 200，实际 {up.status}")
            # 先登记原件元数据再读正文：即使首字节前就断流（cut=0），
            # 备用源站也能凭 ETag/总长完成校验接续
            self.etag, self.total = up.etag, up.total
            self.headers_ready.set()
            pos = self._stream(lease, 0, allow_failover=True)
        finally:
            lease.drop()

        if pos == self.total:
            return
        # 首选源站在声明长度内断流
        if self.secondary is None:
            raise DownloadError(
                f"{self.primary} 在 {pos}/{self.total} 处断流，且无备用源站可接续")
        self._failover(pos)

    def _failover(self, missing_offset: int) -> None:
        """向备用源站请求缺失区间，强 ETag 与总长一致才续发。"""
        origin = self.secondary
        self.resume_offset = missing_offset
        up = self._acquire_open(origin, missing_offset)
        lease = _Lease(origin, up)
        try:
            self._validate_followup(lease.up, origin, missing_offset)
            self.fetches[origin] += 1
            self.origins_used.append(origin)
            pos = self._stream(lease, missing_offset, allow_failover=False)
        finally:
            lease.drop()
        if pos != self.total:
            raise DownloadError(
                f"{origin} 续发后仍在 {pos}/{self.total} 处断流，中止下载")

    def _validate_followup(self, up: UpstreamResponse, origin: str,
                           offset: int) -> None:
        problems = []
        if offset == 0:
            # 缺失偏移为 0：普通 GET 回 200 是合法的“从头续发”
            if up.status != 200:
                problems.append(f"偏移 0 应答应为 200，实际 {up.status}")
        else:
            if up.status != 206:
                problems.append(f"应答状态应为 206，实际 {up.status}")
            if up.range_start != offset:
                problems.append(
                    f"Range 起点应为 {offset}，实际 {up.range_start}")
        if up.etag != self.etag:
            problems.append(
                f"强 ETag 不一致：原件 {self.etag!r}，{origin} {up.etag!r}")
        if up.total != self.total:
            problems.append(
                f"文件总长不一致：原件 {self.total}，{origin} {up.total}")
        if problems:
            raise UpstreamValidationError(
                "续发校验失败（" + "；".join(problems) + "），中止下载")

    def _acquire_open(self, origin: str, offset: int) -> UpstreamResponse:
        if not origin_slots[origin].acquire(self.cancel_event):
            raise DownloadError("下载已取消")
        try:
            return _open_upstream(origin, offset, self.cancel_event)
        except Exception:
            origin_slots[origin].release()
            raise

    def _stream(self, lease: _Lease, start_pos: int,
                allow_failover: bool) -> int:
        """边收边发一个上游应答，返回读到的绝对偏移；处理停读背压与断流。

        退出时 lease 一定已释放（正常 EOF、异常、停读重连都不泄漏源站连接）。
        浏览器断开由 spool.is_finished()（cancel 标志或缓冲关闭）统一感知，
        所有阻塞点都会在短超时后回到该检查，泵线程据此及时退出并释放资源。
        """
        pos = start_pos
        try:
            while not self.spool.is_finished():
                # 停读背压 / 临时盘预算不足：断开上游、释放源站连接，腾出后重连
                if (self.spool.buffered() >= HIGH_WATERMARK
                        or not self.spool.can_accept(READ_CHUNK)):
                    lease.drop()
                    self.spool.wait_until_drained(self.cancel_event)
                    if self.spool.is_finished():
                        raise DownloadError("浏览器已断开，下载终止")
                    reopened = self._reopen(lease.origin, pos)
                    lease = _Lease(lease.origin, reopened)
                try:
                    chunk = lease.up.resp.read(READ_CHUNK)
                except (OSError, http.client.HTTPException) as exc:
                    # 上游异常断连：首选源站按断流处理（交给 failover），其余中止
                    if allow_failover and not self.spool.is_finished():
                        return pos
                    raise DownloadError(
                        f"{lease.origin} 在 {pos} 处连接异常（{exc}），中止下载")
                if self.spool.is_finished():
                    raise DownloadError("浏览器已断开，下载终止")
                if not chunk:
                    return pos  # EOF：调用方判断是完整结束还是中途断流
                if pos + len(chunk) > self.total:
                    raise DownloadError(
                        f"{lease.origin} 发出字节超出声明总长 {self.total}，中止下载")
                if not self.spool.offer(chunk):
                    raise DownloadError("浏览器已断开，下载终止")
                pos += len(chunk)
                self.bytes_delivered = pos
        finally:
            lease.drop()

    def _reopen(self, origin: str, offset: int) -> UpstreamResponse:
        """停读背压后从断点重连同一源站（Range），校验 ETag/总长后继续。"""
        if not origin_slots[origin].acquire(self.cancel_event):
            raise DownloadError("下载已取消")
        try:
            up = _open_upstream(origin, offset, self.cancel_event)
        except Exception:
            origin_slots[origin].release()
            raise
        bad = False
        if offset > 0 and (up.status != 206 or up.range_start != offset):
            bad = True
        if up.etag != self.etag or up.total != self.total:
            bad = True
        if bad:
            up.conn.close()
            origin_slots[origin].release()
            raise UpstreamValidationError(
                f"{origin} 断点重连后 Range/ETag/总长与原件不一致，中止下载")
        self.fetches[origin] += 1
        return up

    # -- 响应生成器侧 --
    def read_chunk(self) -> bytes:
        chunk = self.spool.read(READ_CHUNK)
        self.last_consumed = time.monotonic()  # 续租：有活跃消费者就不回收
        return chunk

    def close(self) -> None:
        """浏览器断开或下载结束：通知泵线程退出并清理临时数据。"""
        if self.closed:
            return
        self.closed = True
        self.cancel_event.set()
        if self.state not in ("complete", "aborted"):
            self.state = "client_gone"
        self.spool.close()
        registry.unwatch(self)

    def snapshot(self) -> SessionSnapshot:
        return SessionSnapshot(
            id=self.id, started_at=self.started_at, primary=self.primary,
            state=self.state, total=self.total, etag=self.etag,
            resume_offset=self.resume_offset, fetches=dict(self.fetches),
            origins_used=list(self.origins_used),
            bytes_delivered=self.bytes_delivered,
            temp_path=self.spool.path, disk_used=self.spool.disk_used,
            error=self.error)


# ---- 会话登记表（页面展示 + 孤儿回收） -------------------------------------
class SessionRegistry:
    def __init__(self):
        self._sessions: list[DownloadSession] = []
        self._watched: set[DownloadSession] = set()
        self._lock = threading.Lock()
        self._reaper = threading.Thread(target=self._reap_loop, daemon=True,
                                        name="dl-reaper")
        self._reaper.start()

    def register(self, session: DownloadSession) -> None:
        with self._lock:
            self._sessions.append(session)
            if len(self._sessions) > HISTORY_LIMIT:
                self._sessions = self._sessions[-HISTORY_LIMIT:]

    def watch(self, session: DownloadSession) -> None:
        with self._lock:
            self._watched.add(session)

    def unwatch(self, session: DownloadSession) -> None:
        with self._lock:
            self._watched.discard(session)

    def _reap_loop(self) -> None:
        """兜底回收：泵线程已死或消费者长期消失的会话，清理其临时数据。

        正常路径由响应生成器的 finally 调 session.close() 即时清理；
        这里只覆盖 WSGI 服务器丢弃迭代器、未调 close() 的情况。
        """
        while True:
            time.sleep(1.0)
            now = time.monotonic()
            with self._lock:
                victims = [s for s in self._watched
                           if s._is_orphaned(now)]
            for s in victims:
                if s.state not in ("complete", "aborted", "client_gone"):
                    s.state = "client_gone"
                s.close()

    def snapshots(self) -> list[SessionSnapshot]:
        with self._lock:
            return [s.snapshot() for s in reversed(self._sessions)]

    def latest(self) -> SessionSnapshot | None:
        items = self.snapshots()
        return items[0] if items else None


registry = SessionRegistry()


def choose_origins(active: bool) -> tuple[str, str | None]:
    """按当前档选首个源站：升档期候选版优先（稳定版兜底接续），否则只走稳定版。"""
    if active:
        return "candidate", "stable"
    return "stable", None


def create_session(active: bool,
                   spool_dir: str | None = None) -> DownloadSession:
    primary, secondary = choose_origins(active)
    session = DownloadSession(primary, secondary, spool_dir=spool_dir)
    registry.register(session)
    session.start()
    return session


def slot_snapshot() -> dict:
    return {name: slot.snapshot() for name, slot in origin_slots.items()}
