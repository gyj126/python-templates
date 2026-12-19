import tkinter as tk
from queue import Empty, Queue
from threading import Event, Thread
from tkinter import ttk


class App:
    def __init__(self, root):
        self.root = root
        root.title("进度条")
        box = ttk.Frame(root, padding=18)
        box.pack(fill="both", expand=True)
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.progress = ttk.Progressbar(box, maximum=10)
        self.progress.pack(fill="x", pady=6)
        self.events = Queue()
        self.stop = Event()
        self.start_button = ttk.Button(box, text="开始", command=self.start)
        self.start_button.pack(side="left")
        ttk.Button(box, text="停止", command=self.stop.set).pack(side="left")
        root.protocol("WM_DELETE_WINDOW", self.close)

    def close(self):
        self.stop.set()
        self.root.destroy()

    def start(self):
        self.start_button.configure(state="disabled")
        self.stop.clear()
        self.status.set("运行中")
        Thread(target=self.work, args=(), daemon=True).start()
        self.root.after(30, self.refresh)

    def work(self, url=None):
        # 后台线程只发送数据，不直接操作 Tk 控件
        try:
            for n in range(1, 11):
                if self.stop.wait(0.1):
                    break
                self.events.put((n, f"处理第 {n} 项"))
            self.events.put((None, "已停止" if self.stop.is_set() else "已完成"))
        except Exception as exc:
            self.events.put((None, f"失败 {exc}"))

    def refresh(self):
        try:
            while True:
                n, text = self.events.get_nowait()
                self.status.set(text)
                self.progress["value"] = 10 if text == "已完成" else n or 0
                if n is None:
                    self.start_button.configure(state="normal")
                    return
        except Empty:
            self.root.after(30, self.refresh)


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
