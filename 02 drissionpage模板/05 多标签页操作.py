# 在同一个浏览器里操作两个标签页。运行后观察第二个标题旁边的标签页总数。

from DrissionPage import Chromium, ChromiumOptions

# 先用示例页验证环境。换网址时，记得同时检查下方的元素定位规则。
URL = "https://example.com"
HEADLESS = False


def main():
    # read_file=False 跳过本地配置文件，下面显式设置的选项更容易复现。
    opts = ChromiumOptions(read_file=False)
    # 自动分配调试端口，降低多个脚本同时启动时发生端口冲突的概率。
    opts.auto_port()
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
        # 保留两个变量就能分别操作页面，无需靠当前窗口焦点区分它们。
        other = browser.new_tab(URL)
        print(other.title, len(browser.get_tabs()))
        # close() 只关闭第二个标签页，下面的 quit() 会退出整个浏览器。
        other.close()
    finally:
        # 本脚本启动的实例由脚本清理，即使读取页面失败也会执行这里。
        browser.quit()


if __name__ == "__main__":
    main()
