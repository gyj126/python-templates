import inspect
from unittest.mock import Mock

import pytest
from conftest import load, paths


@pytest.mark.parametrize("path", [p for n in range(1, 7) for p in paths(n)])
def test_import(path):
    load(path)


def test_extension_missing(monkeypatch):
    monkeypatch.delenv("PLAYWRIGHT_MCP_EXTENSION_TOKEN", raising=False)
    with pytest.raises(KeyError, match="TOKEN"):
        load(paths(1)[2]).main()


def test_failed_publish_keeps_offset(monkeypatch):
    module = load(
        next(p for p in paths(4) if p.parent.name == "同步" and p.name.startswith("03"))
    )
    consumer, producer = Mock(), Mock()
    monkeypatch.setattr(module, "Consumer", lambda _: consumer)
    monkeypatch.setattr(module, "Producer", lambda _: producer)
    msg = Mock()
    msg.value.return_value = b"bad"
    msg.error.return_value = None
    consumer.poll.return_value = msg
    producer.flush.side_effect = RuntimeError("未确认")
    with pytest.raises(RuntimeError, match="未确认"):
        module.Spider().run()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
def test_kafka_worker_logs_missing_config(path, monkeypatch):
    module = load(path)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS")
    spider = module.Spider()
    logs = []
    sink = module.logger.add(logs.append, diagnose=False)
    try:
        spider.run(thread_count=1)
    finally:
        module.logger.remove(sink)
    assert "KeyError: 'KAFKA_BOOTSTRAP_SERVERS'" in "".join(logs)


@pytest.mark.parametrize("path", [p for p in paths(5) if p.parent.name == "线程"])
def test_rabbit_worker_logs_ack_failure(path):
    module = load(path)
    channel = Mock()
    channel.basic_ack.side_effect = OSError("ack failed")
    logs = []
    sink = module.logger.add(logs.append, level="ERROR", diagnose=False)
    try:
        with module.ThreadPoolExecutor(1) as pool:
            pool.submit(module.Spider().execute_task, channel, Mock(), None, b"{}")
    finally:
        module.logger.remove(sink)
    assert "OSError: ack failed" in "".join(logs)


def test_influx_failure_preserves_task_result_and_error(monkeypatch, capsys):
    module = load(
        next(p for p in paths(6) if "InfluxDB" in str(p) and p.name.startswith("03"))
    )
    monkeypatch.setattr(module, "write", Mock(side_effect=OSError("offline")))
    assert module.run_task(lambda: 42) == 42
    with pytest.raises(ValueError, match="task failed"):
        module.run_task(Mock(side_effect=ValueError("task failed")))
    assert "offline" in capsys.readouterr().out


@pytest.mark.parametrize("path", paths(4) + paths(5))
def test_spider_settings(path):
    cls = load(path).Spider
    if path.parent.name in ("同步", "异步"):
        assert cls.group_id == "example_group_id"
    params = inspect.signature(cls.run).parameters
    if (
        "多线程" in path.name
        or "多协程" in path.name
        or path.parent.name in ("线程", "协程")
    ):
        assert params["thread_count"].default is inspect.Parameter.empty
    else:
        assert list(params) == ["self"]
