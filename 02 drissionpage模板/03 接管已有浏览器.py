# 连接已有浏览器并列出标签页。把 CDP_ADDRESS 写成主机:端口，例如 127.0.0.1:9222。
# Chrome 需要事先开启调试，只在可信环境使用这个端口。

import json
import os
from urllib.request import urlopen

from dotenv import load_dotenv
from DrissionPage import Chromium, ChromiumOptions

load_dotenv()


def main():
    # read_file=False 跳过本地配置文件，下面显式设置的选项更容易复现。
    opts = ChromiumOptions(read_file=False)
    # 仅连接已开启调试端口的实例
    address = os.environ["CDP_ADDRESS"]
    # 确保模式匹配，避免 DrissionPage 在有头与无头模式不一致时重启浏览器。
    with urlopen(f"http://{address}/json/version", timeout=5) as response:
        # 调试接口返回 JSON。通过 User-Agent 判断原实例是否使用无头模式。
        agent = json.load(response)["User-Agent"]
    opts.set_address(address).existing_only().headless("headless" in agent.lower())
    # existing_only() 要求连接现有实例，连不上时不会另开一个浏览器。
    browser = Chromium(opts)
    # 这里只读取现有标签页。不要调用 quit()，否则会关闭用户正在用的浏览器。
    for tab in browser.get_tabs():
        # tag:h1 表示按标签名寻找第一个 h1。这里的 timeout 单位是秒。
        print(tab.title, tab.url)


if __name__ == "__main__":
    main()
