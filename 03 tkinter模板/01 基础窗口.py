# 点击“执行”观察文字变化。这个例子展示按钮回调怎样更新另一个控件。

import tkinter as tk
from tkinter import ttk


# 每个 App 对象保存一套控件和状态。通过 self 保存的变量可以在按钮回调中继续使用。
class App:
    def __init__(self, root):
        self.root = root
        root.title("基础窗口")
        # Frame 把相关控件装在一起。padding 指定容器内部留白的大小。
        box = ttk.Frame(root, padding=18)
        # expand 分配多余空间，fill 决定控件沿哪些方向填满这些空间。
        box.pack(fill="both", expand=True)
        # StringVar 与标签的 textvariable 绑定，后续调用 set() 就会更新界面。
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        # command 接收函数本身。写成 self.submit() 会在创建按钮时立即执行。
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        self.status.set("你好，Tkinter")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    # 启动事件循环，等待点击、刷新和关闭等事件。窗口销毁后才会返回。
    root.mainloop()
