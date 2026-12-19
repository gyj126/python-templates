from DrissionPage import Chromium, ChromiumOptions

URL = "https://example.com"
HEADLESS = False


def main():
    opts = ChromiumOptions(read_file=False)
    opts.auto_port()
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
