import os

from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

load_dotenv()


def main():
    with sync_playwright() as p:
        browser = p.chromium.connect_over_cdp(
            os.environ["DEBUG_URL"],
            timeout=120000,
            no_defaults=True,
        )
        # 只读列出标签页，退出 Playwright 时断开连接，保留已有窗口
        for context in browser.contexts:
            for page in context.pages:
                print(page.title(), page.url)


if __name__ == "__main__":
    main()
