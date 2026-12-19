# 通过 Playwright MCP 扩展连接已经打开的 Chrome，打印可访问的标签页。
# 先安装并授权扩展，把令牌填入本地 .env 的 PLAYWRIGHT_MCP_EXTENSION_TOKEN。

import os

from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

# 从 .env 加载连接信息。系统中已经设置的同名变量优先。
load_dotenv()


def main():
    # 同步接口会依次等待每个操作完成。退出 with 时 Playwright 会释放连接。
    with sync_playwright() as p:
        # 未配置此变量时会抛出 KeyError。不要把真实令牌写进源码或打印到日志。
        token = os.environ["PLAYWRIGHT_MCP_EXTENSION_TOKEN"]
        # CDP 是 Chrome 的调试协议。连接已有浏览器时，no_defaults=True 可减少对现有设置的改动。
        browser = p.chromium.connect_over_cdp(
            "extension://chrome",
            headers={
                "x-playwright-extension-token": token,
                # 关闭自动分组并保持后台连接，尽量减少对当前浏览操作的影响。
                "x-playwright-extension-tab-group": "false",
                "x-playwright-extension-background": "true",
            },
            no_defaults=True,
            timeout=30000,
        )
        # 只读列出标签页，退出 Playwright 时断开连接，保留已有窗口
        for context in browser.contexts:
            # 每个上下文可以有多个标签页。输出的 URL 可能带有私人查询参数。
            for page in context.pages:
                print(page.title(), page.url)


# 只有直接运行此文件才调用 main()，从其他脚本导入时不会自动打开浏览器。
if __name__ == "__main__":
    main()
