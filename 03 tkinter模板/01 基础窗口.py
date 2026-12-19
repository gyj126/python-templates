import tkinter as tk
from tkinter import ttk


class App:
    def __init__(self, root):
        self.root = root
        root.title("基础窗口")
        box = ttk.Frame(root, padding=18)
        box.pack(fill="both", expand=True)
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        self.status.set("你好，Tkinter")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
