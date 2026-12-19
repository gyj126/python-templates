# 用固定的用户目录保留浏览状态。调试端口可以变化，保存 Cookie 的目录保持不变。
# 不要同时打开同一个用户目录，也不要把它放进公开仓库。

import socket
from pathlib import Path

from DrissionPage import Chromium, ChromiumOptions

# 先用示例页验证环境。换网址时，记得同时检查下方的元素定位规则。
URL = "https://example.com"
HEADLESS = False
PROFILE = Path.home() / ".templates-drission"


def main():
    # read_file=False 跳过本地配置文件，下面显式设置的选项更容易复现。
    opts = ChromiumOptions(read_file=False)
    # 端口 0 表示让操作系统分配空闲端口。离开 with 后释放套接字供浏览器使用。
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        # getsockname() 返回地址和端口，索引 1 取出端口号。
        opts.set_local_port(sock.getsockname()[1])
    # 再次运行时只要 PROFILE 不变，就会复用这份浏览器数据。
    opts.set_user_data_path(PROFILE)
    # 传入 True 可隐藏窗口，适合已调试完成的任务。
    opts.headless(HEADLESS)
    # 创建浏览器实例前先完成上面的配置。
    browser = Chromium(opts)
    try:
        # 浏览器管理多个标签页，导航和查找元素都在具体的 tab 上执行。
        tab = browser.latest_tab
        tab.get(URL)
        # tag:h1 表示按标签名寻找第一个 h1。这里的 timeout 单位是秒。
        print(tab.title, tab.ele("tag:h1", timeout=5).text)
    finally:
        # 本脚本启动的实例由脚本清理，即使读取页面失败也会执行这里。
        browser.quit()


if __name__ == "__main__":
    main()
