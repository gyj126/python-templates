# 使用临时配置目录和本地 HTTP 页面验证浏览器行为。Tkinter 测试需要桌面环境。

import os
import socket
import subprocess
import sys
import threading
import time
import tkinter as tk
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from conftest import load, paths
from playwright.sync_api import sync_playwright

pytestmark = pytest.mark.desktop


# 这个模块里的用例共享一个临时网站。yield 之前启动服务，全部用例结束后执行清理。
@pytest.fixture(scope="module")
def url():
    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            # 首次访问显示 fresh。脚本写入 localStorage，复用同一份浏览器数据时会显示 again。
            self.wfile.write(
                b'<title>local-test</title><h1>fresh</h1><script>if(localStorage.visited)document.querySelector("h1").textContent="again";localStorage.visited="yes"</script>'
            )

    # 端口 0 让系统分配空闲端口。只监听本机，测试不依赖外部站点。
    http = ThreadingHTTPServer(("127.0.0.1", 0), Page)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{http.server_port}/"
    http.shutdown()
    http.server_close()
    thread.join()


def execute(path, url, profile, **extra):
    env = {
        **os.environ,
        **extra,
    }
    # 子进程无需访问个人扩展令牌，防止测试意外连接真实会话。
    env.pop("PLAYWRIGHT_MCP_EXTENSION_TOKEN", None)
    # 使用当前虚拟环境的 Python 在独立进程中导入脚本，把 URL、配置目录和无头选项换成测试值。
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys,importlib.util
spec=importlib.util.spec_from_file_location("demo",sys.argv[1])
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
m.URL=sys.argv[2]
m.PROFILE=sys.argv[3]
m.HEADLESS=True
m.main()
""",
            str(path),
            url,
            str(profile),
        ],
        cwd=profile,
        env=env,
        text=True,
        capture_output=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


@pytest.mark.parametrize("path", paths(1)[:2] + paths(2)[:2] + paths(2)[3:])
def test_browser(path, url, tmp_path):
    assert "fresh" in execute(path, url, tmp_path)
    # 只有持久化示例复用同一目录再启动一次，检查页面状态是否真的写入磁盘。
    if path.name.startswith("02"):
        assert "again" in execute(path, url, tmp_path)


def test_attach(url, tmp_path):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:" + str(sock.getsockname()[1])
    with sync_playwright() as pw:
        # 用专用的临时 Chrome 实例模拟用户已打开的浏览器，避免操作个人窗口。
        ctx = pw.chromium.launch_persistent_context(
            tmp_path / "cdp",
            channel="chrome",
            headless=True,
            args=["--remote-debugging-port=" + addr.split(":")[1]],
        )
        try:
            tab = ctx.new_page()
            tab.goto(url)
            for path in paths(1)[3:] + [paths(2)[2]]:
                assert "local-test" in execute(
                    path,
                    url,
                    tmp_path,
                    CDP_ADDRESS=addr,
                    CDP_URL="http://" + addr,
                    DEBUG_URL="http://" + addr,
                )
                # 接管脚本退出后，原标签页仍要可用。如果脚本误关浏览器，这里会失败。
                assert tab.title() == "local-test"
        finally:
            ctx.close()


@pytest.mark.parametrize("path", paths(3))
def test_tk(path, url):
    root = tk.Tk()
    # 隐藏真实窗口，仍保留控件和事件循环供测试操作。
    root.withdraw()
    app = load(path).App(root)
    try:
        if hasattr(app, "url"):
            app.url.set(url)
        if hasattr(app, "submit"):
            app.submit()
            assert app.status.get() != "就绪"
        else:
            app.start_button.invoke()
            # 手动推进 Tk 事件循环，并限制等待时间。否则后台线程已结束时界面仍可能未刷新。
            deadline = time.monotonic() + 5
            while app.status.get() != "已完成" and time.monotonic() < deadline:
                root.update()
                time.sleep(0.01)
            assert app.status.get() == "已完成"
            if hasattr(app, "progress"):
                assert app.progress["value"] == 10
            if path.name.startswith("03"):
                app.start()
                # 模拟用户点击停止按钮，检查结束消息能否从工作线程传回主窗口。
                app.stop.set()
                while app.status.get() != "已停止" and time.monotonic() < deadline:
                    root.update()
                assert app.status.get() == "已停止"
        if hasattr(app, "log"):
            assert app.log.get("1.0", "end").strip()
    finally:
        root.destroy()
