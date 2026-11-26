"""诊断包下载演练的共享配置与计数（进程内、线程安全）。

- 两个本地应答服务各提供一份 8 MiB 样例（app/gateway.py 按本模块配置生成）。
- 候选版可设置“断流位置”：应答声明完整 Content-Length，但只发送前 N 字节就断连。
- 稳定版可换一份等长样例：长度始终为 SAMPLE_SIZE，但内容与强 ETag 改变，
  用来演练网关校验失败、中止下载的路径。
- 两侧“实际取正文的请求数”等计数也登记在这里，页面直接展示。
"""
from __future__ import annotations

import threading

SAMPLE_SIZE = 8 * 1024 * 1024  # 8 MiB

_lock = threading.RLock()

# 候选版断流位置：发送多少字节后提前断连；等于 SAMPLE_SIZE 表示不截断
_candidate_cut = SAMPLE_SIZE
# 候选版样例编号（固定一份原件）
_candidate_variant = 0
# 稳定版当前样例编号；换样只换编号，长度始终是 SAMPLE_SIZE
_stable_variant = 0
_stable_swap_count = 0

# 每个源站实际取正文的连接计数（200/206 才算取正文，416 等不计）
_stats: dict[str, dict[str, int]] = {
    "stable": {"body_requests": 0, "full_requests": 0,
               "range_requests": 0, "bytes_sent": 0,
               "active": 0, "peak_active": 0},
    "candidate": {"body_requests": 0, "full_requests": 0,
                  "range_requests": 0, "bytes_sent": 0,
                  "active": 0, "peak_active": 0},
}


def sample_size() -> int:
    return SAMPLE_SIZE


def candidate_variant() -> int:
    return _candidate_variant


def stable_variant() -> int:
    with _lock:
        return _stable_variant


def candidate_cut() -> int:
    """候选版断流位置（字节）；SAMPLE_SIZE 表示不断流。"""
    with _lock:
        return _candidate_cut


def set_candidate_cut(offset: int) -> None:
    if not isinstance(offset, int) or offset < 0 or offset > SAMPLE_SIZE:
        raise ValueError(f"断流位置必须是 0 ~ {SAMPLE_SIZE} 之间的字节数")
    global _candidate_cut
    with _lock:
        _candidate_cut = offset


def disable_candidate_cut() -> None:
    global _candidate_cut
    with _lock:
        _candidate_cut = SAMPLE_SIZE


def swap_stable_sample() -> int:
    """给稳定版换一份等长样例，返回新样例编号（内容与 ETag 随之改变）。"""
    global _stable_variant, _stable_swap_count
    with _lock:
        _stable_variant += 1
        _stable_swap_count += 1
        return _stable_variant


def set_stable_variant(variant: int) -> int:
    """显式设置稳定版样例编号（测试/恢复“与候选版同一份原件”时使用）。"""
    if not isinstance(variant, int) or variant < 0:
        raise ValueError("样例编号必须是非负整数")
    global _stable_variant
    with _lock:
        _stable_variant = variant
        return _stable_variant


def stable_swap_count() -> int:
    with _lock:
        return _stable_swap_count


def fetch_begin(origin: str) -> None:
    with _lock:
        row = _stats[origin]
        row["active"] += 1
        if row["active"] > row["peak_active"]:
            row["peak_active"] = row["active"]


def fetch_end(origin: str) -> None:
    with _lock:
        row = _stats[origin]
        row["active"] = max(0, row["active"] - 1)


def record_body_fetch(origin: str, kind: str, bytes_sent: int) -> None:
    """登记一次取正文的应答。kind: 'full'（200）或 'range'（206）。"""
    with _lock:
        row = _stats[origin]
        row["body_requests"] += 1
        if kind == "range":
            row["range_requests"] += 1
        else:
            row["full_requests"] += 1
        row["bytes_sent"] += int(bytes_sent)


def get_stats() -> dict[str, dict[str, int]]:
    with _lock:
        return {origin: dict(row) for origin, row in _stats.items()}


def reset_stats() -> None:
    with _lock:
        for row in _stats.values():
            row.update(body_requests=0, full_requests=0, range_requests=0,
                       bytes_sent=0, active=0, peak_active=0)


def get_config() -> dict:
    with _lock:
        return {
            "sample_size": SAMPLE_SIZE,
            "candidate_cut": _candidate_cut,
            "cut_enabled": _candidate_cut < SAMPLE_SIZE,
            "candidate_variant": _candidate_variant,
            "stable_variant": _stable_variant,
            "stable_swap_count": _stable_swap_count,
        }


def reset_for_tests() -> None:
    """测试专用：把配置与计数全部恢复初始态。"""
    global _candidate_cut, _stable_variant, _stable_swap_count
    with _lock:
        _candidate_cut = SAMPLE_SIZE
        _stable_variant = 0
        _stable_swap_count = 0
        reset_stats()
