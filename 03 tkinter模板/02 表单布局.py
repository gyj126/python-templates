# 在输入框中修改网址再点“执行”。这里练习读取表单，不会向该网址发送请求。

import tkinter as tk
from tkinter import ttk


# 每个 App 对象保存一套控件和状态。通过 self 保存的变量可以在按钮回调中继续使用。
class App:
    def __init__(self, root):
        self.root = root
        root.title("表单布局")
        # Frame 把相关控件装在一起。padding 指定容器内部留白的大小。
        box = ttk.Frame(root, padding=18)
        # expand 分配多余空间，fill 决定控件沿哪些方向填满这些空间。
        box.pack(fill="both", expand=True)
        # StringVar 与标签的 textvariable 绑定，后续调用 set() 就会更新界面。
        self.status = tk.StringVar(value="就绪")
        ttk.Label(box, textvariable=self.status).pack(anchor="w", pady=6)
        # 输入框和这个变量双向绑定，调用 get() 可以读到用户当前输入的内容。
        self.url = tk.StringVar(value="https://example.com")
        ttk.Label(box, text="目标网址").pack(anchor="w")
        ttk.Entry(box, textvariable=self.url, width=48).pack(fill="x")
        # command 接收函数本身。写成 self.submit() 会在创建按钮时立即执行。
        ttk.Button(box, text="执行", command=self.submit).pack()

    def submit(self):
        # strip() 去掉首尾空白。如果结果为空字符串，or 右侧的提示就会显示出来。
        self.status.set(self.url.get().strip() or "请输入网址")


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    # 启动事件循环，等待点击、刷新和关闭等事件。窗口销毁后才会返回。
    root.mainloop()
