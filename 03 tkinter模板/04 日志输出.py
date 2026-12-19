# 多次点击按钮，观察日志追加和自动滚动。把 append() 用在自己的界面里即可显示新日志。

import tkinter as tk
from tkinter import ttk


# 每个 App 对象保存一套控件和状态。通过 self 保存的变量可以在按钮回调中继续使用。
class App:
    def __init__(self, root):
        self.root = root
        root.title("日志输出")
        # Frame 把相关控件装在一起。padding 指定容器内部留白的大小。
        box = ttk.Frame(root, padding=18)
        # expand 分配多余空间，fill 决定控件沿哪些方向填满这些空间。
        box.pack(fill="both", expand=True)
        # StringVar 与标签的 textvariable 绑定，后续调用 set() 就会更新界面。
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        self.log = tk.Text(box, height=9, width=56, state="disabled")
        self.log.pack(fill="both", expand=True)
        # command 接收函数本身。写成 self.submit() 会在创建按钮时立即执行。
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        self.status.set("日志已更新")
        self.append("任务执行成功")

    def append(self, text):
        # 只读文本框需要临时解锁。写入后滚动到底部，再锁定以防手动编辑。
        self.log.configure(state="normal")
        self.log.insert("end", text + "\n")
        self.log.see("end")
        self.log.configure(state="disabled")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    # 启动事件循环，等待点击、刷新和关闭等事件。窗口销毁后才会返回。
    root.mainloop()
