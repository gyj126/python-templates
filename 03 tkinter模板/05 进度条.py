# 用 10 项模拟任务演示进度条。实际使用时让 maximum 与任务总数一致。

import tkinter as tk
from queue import Empty, Queue
from threading import Event, Thread
from tkinter import ttk


# 每个 App 对象保存一套控件和状态。通过 self 保存的变量可以在按钮回调中继续使用。
class App:
    def __init__(self, root):
        self.root = root
        root.title("进度条")
        # Frame 把相关控件装在一起。padding 指定容器内部留白的大小。
        box = ttk.Frame(root, padding=18)
        # expand 分配多余空间，fill 决定控件沿哪些方向填满这些空间。
        box.pack(fill="both", expand=True)
        # StringVar 与标签的 textvariable 绑定，后续调用 set() 就会更新界面。
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.progress = ttk.Progressbar(box, maximum=10)
        self.progress.pack(fill="x", pady=6)
        # Queue 在两个线程之间传递 (进度, 文字)。Event 是停止标记，由按钮设置、后台线程检查。
        self.events = Queue()
        self.stop = Event()
        self.start_button = ttk.Button(box, text="开始", command=self.start)
        self.start_button.pack(side="left")
        ttk.Button(box, text="停止", command=self.stop.set).pack(side="left")
        # 点窗口关闭按钮时先发出停止信号，再销毁窗口。
        root.protocol("WM_DELETE_WINDOW", self.close)

    def close(self):
        self.stop.set()
        self.root.destroy()

    def start(self):
        # 任务运行期间禁止重复启动。再次启动前清除上一次留下的停止标记。
        self.start_button.configure(state="disabled")
        self.stop.clear()
        self.status.set("运行中")
        # 把耗时工作交给后台线程，让主线程继续处理按钮和窗口事件。
        # daemon=True 表示后台线程不会阻止程序退出，关闭窗口可能中断未完成的工作。
        Thread(target=self.work, args=(), daemon=True).start()
        # 约 30 毫秒后由 Tk 主线程调用 refresh。after 不会让界面停下来等待。
        self.root.after(30, self.refresh)

    def work(self, url=None):
        # 后台线程只发送数据，不直接操作 Tk 控件
        try:
            for n in range(1, 11):
                # 最多等 0.1 秒来模拟一项工作。等待期间收到停止信号会提前返回 True。
                if self.stop.wait(0.1):
                    break
                self.events.put((n, f"处理第 {n} 项"))
            # 用 None 作为结束标记，让界面知道可以重新启用开始按钮。
            self.events.put((None, "已停止" if self.stop.is_set() else "已完成"))
        except Exception as exc:
            self.events.put((None, f"失败 {exc}"))

    def refresh(self):
        try:
            while True:
                # 立即取出一条消息。队列暂时为空时抛出 Empty，避免主线程卡在等待上。
                n, text = self.events.get_nowait()
                self.status.set(text)
                self.progress["value"] = 10 if text == "已完成" else n or 0
                if n is None:
                    self.start_button.configure(state="normal")
                    return
        except Empty:
            # 队列暂时空了，先把控制权交还给界面，稍后再来取消息。
            self.root.after(30, self.refresh)


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    # 启动事件循环，等待点击、刷新和关闭等事件。窗口销毁后才会返回。
    root.mainloop()
