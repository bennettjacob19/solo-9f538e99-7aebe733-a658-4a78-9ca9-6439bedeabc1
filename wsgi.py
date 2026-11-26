"""WSGI 入口：gunicorn/wsgi.py 直接运行。"""
from app import create_app

app = create_app()

if __name__ == "__main__":
    # threaded=True：多笔下载并发；request_handler 的 timeout=None 避免
    # Werkzeug 开发服务器给长下载的处理 socket 加空闲超时（容器内用 gunicorn，无此问题）
    from werkzeug.serving import BaseRequestHandler, run_simple

    class NoTimeoutHandler(BaseRequestHandler):
        timeout = None

    run_simple("0.0.0.0", 8000, app, threaded=True,
               request_handler=NoTimeoutHandler)
