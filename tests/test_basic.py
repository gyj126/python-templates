import inspect
from unittest.mock import MagicMock, Mock

import pytest
from conftest import load, paths


@pytest.mark.parametrize("path", [p for n in range(1, 7) for p in paths(n)])
def test_import(path):
    load(path)


def test_extension_missing(monkeypatch):
    monkeypatch.delenv("PLAYWRIGHT_MCP_EXTENSION_TOKEN", raising=False)
    with pytest.raises(KeyError, match="TOKEN"):
        load(paths(1)[2]).main()


@pytest.mark.parametrize(
    "path", [p for p in paths(4) if p.parent.name == "同步" and "有失败" in p.name]
)
def test_failed_publish_keeps_offset(path, monkeypatch):
    module = load(path)
    consumer, producer = MagicMock(), Mock()
    consumer.__enter__.return_value = consumer
    monkeypatch.setattr(module, "Consumer", lambda _: consumer)
    monkeypatch.setattr(module, "Producer", lambda _: producer)
    msg = Mock()
    msg.value.return_value = b'{"id":2}'
    msg.error.return_value = None
    consumer.poll.return_value = msg

    def fail_delivery():
        producer.produce.call_args.kwargs["on_delivery"]("未确认", msg)

    producer.flush.side_effect = fail_delivery
    spider = module.Spider()
    spider.process = Mock(side_effect=ValueError("页面解析失败"))
    if "多线程" in path.name:
        monkeypatch.setattr(module, "sleep", Mock(side_effect=SystemExit))
        with pytest.raises(SystemExit):
            spider.execute_task()
        assert consumer.__exit__.call_args.args[0] is module.KafkaException
    else:
        with pytest.raises(module.KafkaException, match="未确认"):
            spider.run()
        consumer.close.assert_called_once()
    consumer.commit.assert_not_called()


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
def test_kafka_worker_logs_missing_config(path, monkeypatch):
    module = load(path)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS")
    spider = module.Spider()
    pause = Mock(side_effect=SystemExit)
    monkeypatch.setattr(module, "sleep", pause)
    logs = []
    sink = module.logger.add(logs.append, diagnose=False)
    try:
        with pytest.raises(SystemExit):
            spider.execute_task()
        pause.assert_called_once_with(3)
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


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
@pytest.mark.parametrize("failures", [1, 8])
def test_kafka_recovers_eight_workers(path, failures, monkeypatch):
    from threading import Barrier, get_ident
    from unittest.mock import MagicMock

    module = load(path)
    ready = Barrier(8, timeout=5)
    recovered = Barrier(8, timeout=5)
    active = set()
    clients = []
    pause = Mock()
    monkeypatch.setattr(module, "sleep", pause)
    monkeypatch.setattr(module, "Producer", Mock(), raising=False)

    def poll(timeout):
        active.add(get_ident())
        recovered.wait()
        raise SystemExit

    def connect(config):
        client = MagicMock()
        clients.append(client)
        client.__enter__.return_value = client
        if len(clients) <= 8 and ready.wait() < failures:
            client.poll.side_effect = RuntimeError("模拟消费异常")
        else:
            client.poll.side_effect = poll
        return client

    monkeypatch.setattr(module, "Consumer", connect)
    module.Spider().run(thread_count=8)
    assert len(active) == 8
    assert len(clients) == 8 + failures
    assert pause.call_count == failures
    assert all(client.__exit__.call_count == 1 for client in clients)
