# 不依赖正在运行的中间件。用 Mock 模拟外部服务，只验证模板如何响应成功和失败。
# 可在项目根目录运行 uv run pytest -q tests/test_basic.py。

import inspect
from unittest.mock import MagicMock, Mock

import pytest
from conftest import load, paths


# 参数化会为每个脚本生成独立用例，失败时可定位具体文件。
@pytest.mark.parametrize("path", [p for n in range(1, 7) for p in paths(n)])
def test_import(path):
    load(path)


def test_extension_missing(monkeypatch):
    # 主动移除变量，即使本地已配置扩展令牌也能测试缺少配置的情况。
    monkeypatch.delenv("PLAYWRIGHT_MCP_EXTENSION_TOKEN", raising=False)
    with pytest.raises(KeyError, match="TOKEN"):
        load(paths(1)[2]).main()


@pytest.mark.parametrize(
    "path", [p for p in paths(4) if p.parent.name == "同步" and "有失败" in p.name]
)
def test_failed_publish_keeps_offset(path, monkeypatch):
    module = load(path)
    # MagicMock 可以模拟 with 的进入与退出。返回同一个对象，便于检查它的 commit 调用。
    consumer, producer = MagicMock(), Mock()
    consumer.__enter__.return_value = consumer
    monkeypatch.setattr(module, "Consumer", lambda _: consumer)
    monkeypatch.setattr(module, "Producer", lambda _: producer)
    msg = Mock()
    msg.value.return_value = b'{"id":2}'
    msg.error.return_value = None
    consumer.poll.return_value = msg

    # 模拟 flush 触发投递回调，从实际调用中取出回调，确保测试走到模板自己的错误处理逻辑。
    def fail_delivery():
        producer.produce.call_args.kwargs["on_delivery"]("未确认", msg)

    producer.flush.side_effect = fail_delivery
    spider = module.Spider()
    spider.process = Mock(side_effect=ValueError("页面解析失败"))
    # 用 SystemExit 跳出无限重试循环。它不会被 except Exception 捕获，测试也不用真的等 3 秒。
    monkeypatch.setattr(module, "sleep", Mock(side_effect=SystemExit))
    with pytest.raises(SystemExit):
        spider.execute_task()
    assert consumer.__exit__.call_args.args[0] is module.KafkaException
    # 失败队列没有确认收到消息，原消息就必须保留在未提交状态。
    consumer.commit.assert_not_called()


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
def test_kafka_worker_logs_missing_config(path, monkeypatch):
    module = load(path)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS")
    spider = module.Spider()
    pause = Mock(side_effect=SystemExit)
    monkeypatch.setattr(module, "sleep", pause)
    logs = []
    # 临时把日志也写进列表，便于断言异常是否可见。finally 中只移除本次添加的输出目标。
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
    # 模拟业务成功后连接断开，检查线程池中发生的确认错误是否有日志。
    channel.basic_ack.side_effect = OSError("ack failed")
    logs = []
    # 临时把日志也写进列表，便于断言异常是否可见。finally 中只移除本次添加的输出目标。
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
    # 让每次指标写入都失败，同时检查成功返回值和业务异常能否原样传给调用者。
    monkeypatch.setattr(module, "write", Mock(side_effect=OSError("offline")))
    assert module.run_task(lambda: 42) == 42
    with pytest.raises(ValueError, match="task failed"):
        module.run_task(Mock(side_effect=ValueError("task failed")))
    assert "offline" in capsys.readouterr().out


@pytest.mark.parametrize("path", paths(4) + paths(5))
def test_spider_settings(path):
    module = load(path)
    cls = module.Spider
    if path in paths(4):
        assert issubclass(cls, module.BaseSpider)
        for name in ("task_topic", "group_id"):
            assert not hasattr(module.BaseSpider, name)
            assert vars(cls)[name]
    # 直接检查入口签名。Parameter.empty 表示没有默认值，调用方必须传入并发数。
    params = inspect.signature(cls.run).parameters
    if inspect.iscoroutinefunction(cls.run):
        assert "thread_count" not in params
        assert params["coroutine_count"].default is inspect.Parameter.empty
    elif "多线程" in path.name or path.parent.name == "线程":
        assert params["thread_count"].default is inspect.Parameter.empty
    else:
        assert list(params) == ["self"]


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
@pytest.mark.parametrize("failures", [1, 8])
def test_kafka_recovers_eight_workers(path, failures, monkeypatch):
    from threading import Barrier, get_ident
    from unittest.mock import MagicMock

    module = load(path)
    # 第一道屏障等 8 个线程全部就绪，第二道屏障检查发生故障后能否恢复到 8 个并发任务。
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
        # 只给初始的 8 个连接注入故障。wait 返回不同序号，可选中其中 1 个或全部 8 个。
        if len(clients) <= 8 and ready.wait() < failures:
            client.poll.side_effect = RuntimeError("模拟消费异常")
        else:
            client.poll.side_effect = poll
        return client

    monkeypatch.setattr(module, "Consumer", connect)
    module.Spider().run(thread_count=8)
    assert len(active) == 8
    # 每次异常都应多创建一个客户端；健康线程无需重建，所有进入过的上下文都应退出。
    assert len(clients) == 8 + failures
    assert pause.call_count == failures
    assert all(client.__exit__.call_count == 1 for client in clients)


@pytest.mark.parametrize("path", [p for p in paths(4) if "多协程" in p.name])
@pytest.mark.parametrize("failures", [1, 8])
def test_kafka_recovers_eight_coroutines(path, failures, monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    module = load(path)
    clients = []
    active = set()

    async def check():
        ready = asyncio.Barrier(8)
        recovered = asyncio.Event()

        async def receive(*args):
            active.add(asyncio.current_task())
            if len(active) == 8:
                recovered.set()
            # 保持连接，直到测试取消 run()。
            await asyncio.Future()

        async def disconnect(*args):
            await ready.wait()
            raise ConnectionError("模拟消费中断")

        async def healthy(*args):
            await ready.wait()
            await receive()

        def connect(*args, **kwargs):
            client = MagicMock()
            clients.append(client)
            client.__aenter__.return_value = client
            client.subscribe = AsyncMock()
            # 首轮的 8 个消费者同时开始。只让指定数量的连接失败一次。
            action = disconnect if len(clients) <= failures else healthy
            if len(clients) > 8:
                action = receive
            client.getone = client.poll = AsyncMock(side_effect=action)
            return client

        monkeypatch.setattr(module, "Consumer", connect)
        for name in ("AIOKafkaProducer", "AIOProducer"):
            monkeypatch.setattr(module, name, MagicMock(), raising=False)
        pause = AsyncMock()
        monkeypatch.setattr(asyncio, "sleep", pause)
        job = asyncio.create_task(module.Spider().run(coroutine_count=8))
        try:
            await asyncio.wait_for(recovered.wait(), timeout=5)
            assert len(clients) == 8 + failures
            assert pause.await_count == failures
            assert all(c.__aexit__.await_count == 1 for c in clients[:failures])
            assert all(not c.__aexit__.called for c in clients[failures:])
        finally:
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job

    asyncio.run(check())
