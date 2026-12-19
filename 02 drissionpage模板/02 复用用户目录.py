import socket
from pathlib import Path

from DrissionPage import Chromium, ChromiumOptions

URL = "https://example.com"
HEADLESS = False
PROFILE = Path.home() / ".templates-drission"


def main():
    opts = ChromiumOptions(read_file=False)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        opts.set_local_port(sock.getsockname()[1])
    opts.set_user_data_path(PROFILE)
    opts.headless(HEADLESS)
    browser = Chromium(opts)
    try:
        tab = browser.latest_tab
        tab.get(URL)
        print(tab.title, tab.ele("tag:h1", timeout=5).text)
    finally:
        browser.quit()


if __name__ == "__main__":
    main()
