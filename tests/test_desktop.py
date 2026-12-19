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


@pytest.fixture(scope="module")
def url():
    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(
                b'<title>local-test</title><h1>fresh</h1><script>if(localStorage.visited)document.querySelector("h1").textContent="again";localStorage.visited="yes"</script>'
            )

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
    env.pop("PLAYWRIGHT_MCP_EXTENSION_TOKEN", None)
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
    if path.name.startswith("02"):
        assert "again" in execute(path, url, tmp_path)


def test_attach(url, tmp_path):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:" + str(sock.getsockname()[1])
    with sync_playwright() as pw:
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
                assert tab.title() == "local-test"
        finally:
            ctx.close()


@pytest.mark.parametrize("path", paths(3))
def test_tk(path, url):
    root = tk.Tk()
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
            deadline = time.monotonic() + 5
            while app.status.get() != "已完成" and time.monotonic() < deadline:
                root.update()
                time.sleep(0.01)
            assert app.status.get() == "已完成"
            if hasattr(app, "progress"):
                assert app.progress["value"] == 10
            if path.name.startswith("03"):
                app.start()
                app.stop.set()
                while app.status.get() != "已停止" and time.monotonic() < deadline:
                    root.update()
                assert app.status.get() == "已停止"
        if hasattr(app, "log"):
            assert app.log.get("1.0", "end").strip()
    finally:
        root.destroy()
