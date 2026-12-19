from playwright.sync_api import sync_playwright

URL = "https://example.com"
HEADLESS = False


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=HEADLESS)
        try:
            page = browser.new_page()
            page.goto(URL, timeout=15000)
            print(page.title(), page.locator("h1").first.inner_text(timeout=5000))
        finally:
            browser.close()


if __name__ == "__main__":
    main()
