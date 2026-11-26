"""灰度升档演练单服务：Flask 应用工厂与路由。"""
from __future__ import annotations

import glob
import os

from flask import (Flask, Response, abort, flash, redirect, render_template,
                   request, stream_with_context, url_for)

from . import download, downloadconfig as dc, services
from .db import connect, init_db
from .gateway import start_answer_services, trial_request
from .timeutil import (
    ValidationError,
    bp_to_percent,
    parse_limit_bp,
    parse_ratio_bp,
    parse_utc_minute,
)


def _cleanup_stale_spool() -> None:
    """启动时清掉上次进程遗留的临时分片（正常运行会在每笔结束时清理）。"""
    pattern = os.path.join(download.default_spool_dir(), "gray-dl-*.part")
    for path in glob.glob(pattern):
        try:
            os.unlink(path)
        except OSError:
            pass


def create_app(start_services: bool = True) -> Flask:
    app = Flask(__name__)
    app.secret_key = os.environ.get("GRAY_SECRET_KEY", "gray-release-demo-secret")
    init_db()
    _cleanup_stale_spool()
    if start_services:
        start_answer_services()

    app.template_filter("pct")(bp_to_percent)

    def db():
        return connect()

    @app.route("/", methods=["GET"])
    def index():
        conn = db()
        try:
            state = services.get_state(conn)
            return render_template(
                "index.html",
                state=state,
                overview=services.overview(conn),
                logs=services.recent_logs(conn),
                latest=services.latest_correction(conn),
                endpoints=start_answer_services() if start_services else None,
                dl_config=dc.get_config(),
                dl_stats=dc.get_stats(),
                dl_slots=download.slot_snapshot(),
                dl_sessions=download.registry.snapshots(),
                disk_budget=download.disk_budget,
            )
        finally:
            conn.close()

    @app.route("/ramp", methods=["POST"])
    def ramp():
        try:
            start = parse_utc_minute(request.form.get("window_start"), "起始分钟")
            end = parse_utc_minute(request.form.get("window_end"), "结束分钟")
            ratio_bp = parse_ratio_bp(request.form.get("target_ratio"),
                                      "目标分流比例")
            limit_bp = parse_limit_bp(request.form.get("error_limit"),
                                      "错误率上限")
            conn = db()
            try:
                result = services.submit_ramp(conn, start, end, ratio_bp, limit_bp)
            finally:
                conn.close()
            flash(result["message"],
                  "success" if result["accepted"] else "warning")
        except ValidationError as exc:
            flash(str(exc), "error")
        return redirect(url_for("index"))

    @app.route("/correct", methods=["POST"])
    def correct():
        minutes = request.form.getlist("minute[]")
        reqs = request.form.getlist("requests[]")
        fails = request.form.getlist("failures[]")
        try:
            conn = db()
            try:
                result = services.submit_correction(
                    conn, list(zip(minutes, reqs, fails)))
            finally:
                conn.close()
            flash(result["message"],
                  "success" if result["accepted"] else "error")
        except ValidationError as exc:
            flash(str(exc), "error")
        return redirect(url_for("index"))

    @app.route("/trial", methods=["POST"])
    def trial():
        conn = db()
        try:
            state = services.get_state(conn)
            payload = trial_request(bool(state["active"]),
                                    state["target_ratio_bp"])
        finally:
            conn.close()
        flash(
            f"试请求实际应答版本：{payload['version']}"
            f"（{payload['service']} 服务，按当前分流规则命中 {payload['target']}）",
            "info")
        return redirect(url_for("index"))

    # ------------------------------------------------- 诊断包下载演练
    @app.route("/diagnostic/download", methods=["GET"])
    def diagnostic_download():
        """经网关下载 8 MiB 诊断包；候选版断流时在同一响应里向稳定版续发。"""
        conn = db()
        try:
            state = services.get_state(conn)
            active = bool(state["active"])
        finally:
            conn.close()

        session = download.create_session(active)
        # 等泵线程拿到首个源站的应答头（或立即失败）
        if not session.headers_ready.wait(timeout=20):
            session.close()
            abort(502, "等待源站应答头超时")
        if session.header_error is not None:
            session.close()
            abort(502, session.header_error)

        total = session.total
        etag = session.etag

        @stream_with_context
        def generate():
            try:
                while True:
                    chunk = session.read_chunk()
                    if not chunk:
                        break
                    yield chunk
            except download.DownloadError:
                # 校验失败/上游中止/浏览器断开：停止发数据并结束响应。
                # 响应头已声明完整 Content-Length，实际字节更少，
                # 浏览器据此识别“下载不完整”（生产 WSGI 服务器同样表现为提前断连）。
                return
            finally:
                # 下载结束或浏览器断开：清理该笔临时数据与连接
                session.close()

        resp = Response(generate(), status=200, mimetype="application/octet-stream")
        # 声明完整长度：若网关中止，实际字节数少于此值，浏览器据此识别下载不完整
        resp.headers["Content-Length"] = str(total)
        resp.headers["ETag"] = etag
        resp.headers["Accept-Ranges"] = "bytes"
        resp.headers["X-Gateway-Primary"] = session.primary
        resp.headers["Content-Disposition"] = (
            'attachment; filename="diagnostic-package.bin"')
        return resp

    @app.route("/diagnostic/cut", methods=["POST"])
    def diagnostic_cut():
        """设置候选版断流位置（字节偏移）；留空或填到总长即关闭断流。"""
        raw = (request.form.get("cut_offset") or "").strip()
        try:
            if raw == "":
                dc.disable_candidate_cut()
                flash("已关闭候选版断流：候选版将完整发送 8 MiB 样例", "info")
            else:
                offset = int(raw)
                dc.set_candidate_cut(offset)
                if offset >= dc.sample_size():
                    flash("断流位置等于总长，候选版不会提前断流", "info")
                else:
                    flash(f"已设置候选版断流位置：发送前 {offset} 字节后断连",
                          "success")
        except ValueError as exc:
            flash(str(exc), "error")
        return redirect(url_for("index"))

    @app.route("/diagnostic/swap-stable", methods=["POST"])
    def diagnostic_swap_stable():
        """给稳定版换一份等长样例（长度不变，强 ETag 改变）。"""
        variant = dc.swap_stable_sample()
        flash(f"稳定版已换第 {variant} 份等长样例（8 MiB，长度不变、强 ETag 改变）",
              "success")
        return redirect(url_for("index"))

    @app.route("/diagnostic/reset-stats", methods=["POST"])
    def diagnostic_reset_stats():
        dc.reset_stats()
        flash("已清零两侧取正文请求计数（不影响断流位置与样例）", "info")
        return redirect(url_for("index"))

    return app
