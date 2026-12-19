import tkinter as tk
from tkinter import ttk


class App:
    def __init__(self, root):
        self.root = root
        root.title("日志输出")
        box = ttk.Frame(root, padding=18)
        box.pack(fill="both", expand=True)
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.log = tk.Text(box, height=9, width=56, state="disabled")
        self.log.pack(fill="both", expand=True)
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        self.status.set("日志已更新")
        self.append("任务执行成功")

    def append(self, text):
        self.log.configure(state="normal")
        self.log.insert("end", text + "\n")
        self.log.see("end")
        self.log.configure(state="disabled")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
