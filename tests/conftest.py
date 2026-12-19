import importlib.util
from pathlib import Path

import pytest

root = Path(__file__).resolve().parents[1]


def paths(n):
    return sorted(next(root.glob(f"{n:02} *")).rglob("*.py"))


def load(path):
    spec = importlib.util.spec_from_file_location("example", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    monkeypatch.setenv("AMQP_URL", "amqp://guest:guest@127.0.0.1:15673/%2F")
    monkeypatch.setenv("INFLUX_URL", "http://127.0.0.1:18181")
