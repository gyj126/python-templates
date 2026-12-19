from pathlib import Path

from playwright.sync_api import sync_playwright

URL = "https://example.com"
HEADLESS = False
PROFILE = Path.home() / ".templates-playwright"


def main():
    with sync_playwright() as p:
        context = p.chromium.launch_persistent_context(
            PROFILE, channel="chrome", headless=HEADLESS
        )
        try:
            page = context.new_page()
            page.goto(URL, timeout=15000)
            print(page.title(), page.locator("h1").first.inner_text(timeout=5000))
        finally:
            context.close()


if __name__ == "__main__":
    main()
