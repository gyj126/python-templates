import tkinter as tk
from tkinter import ttk


class App:
    def __init__(self, root):
        self.root = root
        root.title("表单布局")
        box = ttk.Frame(root, padding=18)
        box.pack(fill="both", expand=True)
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.url = tk.StringVar(value="https://example.com")
        ttk.Label(box, text="目标网址").pack(anchor="w")
        ttk.Entry(box, textvariable=self.url, width=48).pack(fill="x")
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        self.status.set(self.url.get().strip() or "请输入网址")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
