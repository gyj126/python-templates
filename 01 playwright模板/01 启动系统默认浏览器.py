# 用 Playwright 启动本机安装的 Chrome，访问网页并输出标题和第一个一级标题。
# 先用示例网址运行，再换成自己的 URL。目标网页需要有 <h1> 元素。

from playwright.sync_api import sync_playwright

URL = "https://example.com"
# 调试时保留 False 可以看到窗口。改成 True 后浏览器仍会执行网页脚本。
HEADLESS = False


def main():
    # 同步接口会依次等待每个操作完成。退出 with 时 Playwright 会释放连接。
    with sync_playwright() as p:
        # channel 指定浏览器发行版。即使系统默认是 Safari，这里启动的也是 Chrome。
        browser = p.chromium.launch(channel="chrome", headless=HEADLESS)
        try:
            # page 代表一个标签页。在这个标签页上完成导航、定位和读取。
            page = browser.new_page()
            # Playwright 的超时单位是毫秒。这里给页面加载留 15 秒。
            page.goto(URL, timeout=15000)
            # locator("h1") 按 CSS 选择器定位元素。first 只取第一个，5 秒内找不到会抛出异常。
            print(page.title(), page.locator("h1").first.inner_text(timeout=5000))
        # 即使导航超时或找不到元素，也要关闭本脚本启动的浏览器。
        finally:
            browser.close()


# 只有直接运行此文件才调用 main()，从其他脚本导入时不会自动打开浏览器。
if __name__ == "__main__":
    main()
