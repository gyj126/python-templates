import os

from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

load_dotenv()


def main():
    with sync_playwright() as p:
        token = os.environ["PLAYWRIGHT_MCP_EXTENSION_TOKEN"]
        browser = p.chromium.connect_over_cdp(
            "extension://chrome",
            headers={
                "x-playwright-extension-token": token,
                "x-playwright-extension-tab-group": "false",
                "x-playwright-extension-background": "true",
            },
            no_defaults=True,
            timeout=30000,
        )
        # 只读列出标签页，退出 Playwright 时断开连接，保留已有窗口
        for context in browser.contexts:
            for page in context.pages:
                print(page.title(), page.url)


if __name__ == "__main__":
    main()
