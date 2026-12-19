# 复用专用浏览器目录。连续运行两次时，第二次可以读到第一次保存的 Cookie 等数据。
# 先在测试站点尝试。目录里可能包含登录信息，不要提交到 Git 或与他人共享。

from pathlib import Path

from playwright.sync_api import sync_playwright

URL = "https://example.com"
# 调试时保留 False 可以看到窗口。改成 True 后浏览器仍会执行网页脚本。
HEADLESS = False
# Path.home() 指向当前用户的主目录。不要同时用两个浏览器打开同一份配置。
PROFILE = Path.home() / ".templates-playwright"


def main():
    # 同步接口会依次等待每个操作完成。退出 with 时 Playwright 会释放连接。
    with sync_playwright() as p:
        # 持久化启动直接返回浏览器上下文。上下文管理一组共享 Cookie 等状态的页面。
        context = p.chromium.launch_persistent_context(
            PROFILE, channel="chrome", headless=HEADLESS
        )
        try:
            # page 代表一个标签页。在这个标签页上完成导航、定位和读取。
            page = context.new_page()
            # Playwright 的超时单位是毫秒。这里给页面加载留 15 秒。
            page.goto(URL, timeout=15000)
            # locator("h1") 按 CSS 选择器定位元素。first 只取第一个，5 秒内找不到会抛出异常。
            print(page.title(), page.locator("h1").first.inner_text(timeout=5000))
        # 即使导航超时或找不到元素，也要关闭本脚本启动的浏览器。
        finally:
            context.close()


# 只有直接运行此文件才调用 main()，从其他脚本导入时不会自动打开浏览器。
if __name__ == "__main__":
    main()
