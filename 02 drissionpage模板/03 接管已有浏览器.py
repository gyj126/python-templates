import json
import os
from urllib.request import urlopen

from dotenv import load_dotenv
from DrissionPage import Chromium, ChromiumOptions

load_dotenv()


def main():
    opts = ChromiumOptions(read_file=False)
    # 仅连接已开启调试端口的实例
    address = os.environ["CDP_ADDRESS"]
    # 确保模式匹配，避免 DrissionPage 在有头与无头模式不一致时重启浏览器。
    with urlopen(f"http://{address}/json/version", timeout=5) as response:
        agent = json.load(response)["User-Agent"]
    opts.set_address(address).existing_only().headless("headless" in agent.lower())
    browser = Chromium(opts)
    for tab in browser.get_tabs():
        print(tab.title, tab.url)


if __name__ == "__main__":
    main()
