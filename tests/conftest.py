# pytest 会自动发现这个文件。这里集中处理模板定位、按路径导入和测试环境隔离。

import importlib.util
from pathlib import Path

import pytest

# 从当前文件往上两层定位项目根目录，避免依赖启动 pytest 的工作目录。
root = Path(__file__).resolve().parents[1]


def paths(n):
    # 先按数字前缀选目录，再递归找脚本。排序后参数化测试的顺序可预测。
    # 推送脚本单独测试，不参与爬虫消费测试。
    return sorted(
        p
        for p in next(root.glob(f"{n:02} *")).rglob("*.py")
        if p.name != "00 任务推送.py"
    )


def load(path):
    # 模板文件名带空格和中文编号。用文件路径构造模块描述，保留模板原有文件名。
    spec = importlib.util.spec_from_file_location("example", path)
    module = importlib.util.module_from_spec(spec)
    # 执行模块顶层代码。模块名为 example，因此不会触发脚本的 __main__ 入口。
    spec.loader.exec_module(module)
    return module


# autouse 让每个测试自动应用这个准备步骤。monkeypatch 的更改在用例结束后还原。
@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    # 禁止读取本机 .env，避免测试误连开发者平时使用的服务。下方端口对应 compose.yaml。
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    monkeypatch.setenv("AMQP_URL", "amqp://guest:guest@127.0.0.1:15673/%2F")
    monkeypatch.setenv("INFLUX_URL", "http://127.0.0.1:18181")
