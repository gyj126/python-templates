import tkinter as tk
from queue import Empty, Queue
from threading import Event, Thread
from tkinter import ttk
from urllib.request import urlopen


class App:
    def __init__(self, root):
        self.root = root
        root.title("爬虫控制面板")
        box = ttk.Frame(root, padding=18)
        box.pack(fill="both", expand=True)
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.url = tk.StringVar(value="https://example.com")
        ttk.Label(box, text="目标网址").pack(anchor="w")
        ttk.Entry(box, textvariable=self.url, width=48).pack(fill="x")
        self.log = tk.Text(box, height=9, width=56, state="disabled")
        self.log.pack(fill="both", expand=True)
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
        Thread(target=self.work, args=(self.url.get(),), daemon=True).start()
        self.root.after(30, self.refresh)

    def work(self, url=None):
        # 后台线程只发送数据，不直接操作 Tk 控件
        try:
            if not url.startswith(("http://", "https://")):
                raise ValueError("请输入 HTTP 或 HTTPS 网址")
            with urlopen(url, timeout=5) as response:
                for n in range(1, 11):
                    if self.stop.is_set():
                        break
                    chunk = response.read(4096)
                    if not chunk:
                        break
                    self.events.put((n, f"第 {n} 块读取了 {len(chunk)} 字节"))
            self.events.put((None, "已停止" if self.stop.is_set() else "已完成"))
        except Exception as exc:
            self.events.put((None, f"失败 {exc}"))

    def refresh(self):
        try:
            while True:
                n, text = self.events.get_nowait()
                self.status.set(text)
                self.append(text)
                self.progress["value"] = 10 if text == "已完成" else n or 0
                if n is None:
                    self.start_button.configure(state="normal")
                    return
        except Empty:
            self.root.after(30, self.refresh)

    def append(self, text):
        self.log.configure(state="normal")
        self.log.insert("end", text + "\n")
        self.log.see("end")
        self.log.configure(state="disabled")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
