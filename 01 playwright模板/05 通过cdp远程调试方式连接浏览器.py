# 通过明确的 CDP 地址连接已开启调试的 Chrome。
# 先在 .env 设置 CDP_URL，例如 http://127.0.0.1:9222。请只连接自己的可信浏览器。

import os

from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

# 从 .env 加载连接信息。系统中已经设置的同名变量优先。
load_dotenv()


def main():
    # 同步接口会依次等待每个操作完成。退出 with 时 Playwright 会释放连接。
    with sync_playwright() as p:
        # CDP 是 Chrome 的调试协议。连接已有浏览器时，no_defaults=True 可减少对现有设置的改动。
        browser = p.chromium.connect_over_cdp(
            os.environ["CDP_URL"],
            timeout=15000,
            no_defaults=True,
        )
        # 只读列出标签页，退出 Playwright 时断开连接，保留已有窗口
        for context in browser.contexts:
            # 每个上下文可以有多个标签页。输出的 URL 可能带有私人查询参数。
            for page in context.pages:
                print(page.title(), page.url)


# 只有直接运行此文件才调用 main()，从其他脚本导入时不会自动打开浏览器。
if __name__ == "__main__":
    main()
