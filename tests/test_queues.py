# 用真实消息队列验证提交、失败分流和中断恢复。运行 ./tests/run.sh tests/test_queues.py。
import asyncio
import json
import os
import signal
import subprocess
import sys
import time
import uuid

import pika
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from conftest import load, paths

pytestmark = pytest.mark.docker


def uid():
    # 每次生成新的主题、消费组或队列名，避免读到其他用例的消息和消费进度。
    return "test_" + uuid.uuid4().hex


@pytest.mark.parametrize(
    "path, concurrency",
    [(p, 1) for p in paths(4)] + [(p, 2) for p in paths(4) if "多协程" in p.name],
)
def test_kafka(path, concurrency, monkeypatch):
    module = load(path)
    topic, failed, group = uid(), uid(), uid()
    module.Spider.task_topic = topic
    module.Spider.group_id = group
    module.Spider.failed_topic = failed
    config = {"bootstrap.servers": "127.0.0.1:19092"}
    admin = AdminClient(config)
    for future in admin.create_topics(
        [NewTopic(t, 1, 1) for t in (topic, failed)]
    ).values():
        future.result(10)
    producer = Producer(config)
    # 三条消息写入同一个分区。最后一条带旧错误，验证再次失败时是否覆盖原因。
    for value in [b'{"id":1}', b'{"id":2}', b'{"id":4,"error_message":"old"}']:
        producer.produce(topic, value, key=b"key")
    assert producer.flush(10) == 0
    seen = []

    def process(task):
        seen.append(task["id"])
        if task["id"] == 2:
            raise ValueError("页面解析失败")
        if task["id"] == 4:
            raise TimeoutError("请求超时")

    # 用测试专用信号结束常驻循环。继承 BaseException 可以绕过业务代码的 except Exception。
    class Done(BaseException):
        pass

    async def run(n):
        # 单协程用例在首次提交前断开，重连后同一条消息应再次投递。
        simulate_disconnect = concurrency == 1 and not seen

        class TestConsumer(real_consumer):
            # 记录创建 Consumer 的协程，确保没有共用一个拉取消息的协程。
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                started.add(asyncio.current_task())

            async def commit(self, *args, **kwargs):
                if simulate_disconnect and len(seen) == 1:
                    raise ConnectionError("模拟首次提交失败")
                # 先让真实客户端提交，再判断测试是否结束，避免只验证到内存中的状态。
                await super().commit(*args, **kwargs)
                if len(seen) == expected_count:
                    raise Done

        started = set()
        spider = module.Spider()
        expected_count = len(seen) + n + int(simulate_disconnect)
        monkeypatch.setattr(module, "Consumer", TestConsumer)

        async def async_process(task):
            await asyncio.sleep(0.05)
            process(task)

        spider.process = async_process
        try:
            await spider.run(coroutine_count=concurrency)
        # TaskGroup 会把子任务的异常组合起来。这里只处理退出信号，其余异常仍会导致测试失败。
        except* Done:
            pass
        assert len(started) == concurrency
        if simulate_disconnect:
            assert seen[:2] == [1, 1]
            seen.pop(0)

    real_consumer = module.Consumer
    interrupted = []

    def consume(n):
        if "多协程" in path.name:
            asyncio.run(run(n))
        else:

            class TestConsumer(Consumer):
                def poll(self, timeout):
                    msg = super().poll(timeout)
                    if msg is not None and not interrupted:
                        # 首次取到消息就模拟故障。重建消费者后，应从尚未提交的第一条消息开始处理。
                        interrupted.append(msg.offset())
                        raise RuntimeError("模拟提交前消费者异常")
                    return msg

                def commit(self, **kwargs):
                    nonlocal n
                    super().commit(**kwargs)
                    n -= 1
                    if not n:
                        raise Done

            monkeypatch.setattr(module, "Consumer", TestConsumer)
            spider = module.Spider()
            spider.process = process
            spider.run(thread_count=concurrency)
            assert n == 0

    consume(3)
    if "多线程" in path.name:
        assert interrupted == [0]
    c = Consumer({**config, "group.id": group, "enable.auto.commit": False})
    try:
        # 三条消息的 offset 为 0、1、2。Kafka 记录下一条要读的位置，因此预期是 3。
        assert c.committed([TopicPartition(topic, 0)], timeout=5)[0].offset == 3
        expected = 2 if "有失败" in path.name else 0
        assert (
            c.get_watermark_offsets(TopicPartition(failed, 0), timeout=5)[1] == expected
        )
        if expected:
            # 直接从失败主题的开头读取，检查原消息的键和新增的错误原因。
            c.assign([TopicPartition(failed, 0, 0)])
            messages = c.consume(2, timeout=5)
            assert len(messages) == 2 and all(m.key() == b"key" for m in messages)
            failures = [json.loads(m.value()) for m in messages]
            assert {"id": 2, "error_message": "页面解析失败"} in failures
            assert {"id": 4, "error_message": "请求超时"} in failures
        producer.produce(topic, b'{"id":3}')
        assert producer.flush(5) == 0
        # 用同一个消费组重新启动，验证只收到刚追加的消息。
        consume(1)
        assert sorted(seen) == [1, 2, 3, 4]
    finally:
        c.close()


@pytest.mark.parametrize("path", paths(5))
def test_rabbit(path):
    queue = uid()
    # 在子进程中启动常驻消费者，父进程负责投递消息、检查队列并模拟按下 Ctrl+C。
    code = """
import importlib.util,sys,asyncio
spec=importlib.util.spec_from_file_location("demo",sys.argv[1])
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
spider=module.Spider()
spider.queue=sys.argv[2]
spider.failed=spider.queue+".dead"
spider.exchange=spider.queue+".dlx"
def process(task):
    print(task["id"],flush=True)
    if task["id"]==2:
        raise ValueError("demo")
async def async_process(task):
    process(task)
try:
    if asyncio.iscoroutinefunction(spider.run):
        spider.process=async_process
        asyncio.run(spider.run(coroutine_count=2))
    else:
        spider.process=process
        if hasattr(spider,"execute_task"):
            spider.run(thread_count=2)
        else:
            spider.run()
except KeyboardInterrupt:
    pass
"""
    conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
    ch = conn.channel()
    # 关闭拿到消息但还未确认的通道，验证消息重新入队
    args = (
        {
            "x-dead-letter-exchange": queue + ".dlx",
            "x-dead-letter-routing-key": queue + ".dead",
        }
        if "有死信" in path.name
        else {}
    )
    ch.queue_declare(queue, durable=True, arguments=args)
    for value in [b'{"id":1}', b"bad", b'{"id":2}']:
        ch.basic_publish("", queue, value)
    assert ch.basic_get(queue)[0]
    ch.close()
    ch = conn.channel()
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(path), queue],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        for _ in range(80):
            # passive 只查询已有队列。message_count 只统计等待投递的消息，不包含已投递但未确认的消息。
            info = ch.queue_declare(queue, passive=True).method
            if (
                info.consumer_count == (2 if path.parent.name == "协程" else 1)
                and not info.message_count
            ):
                break
            assert proc.poll() is None
            time.sleep(0.1)
        else:
            pytest.fail("消费者数量或队列状态不符合预期")
        time.sleep(0.5)
        proc.send_signal(signal.SIGINT)
        output, _ = proc.communicate(timeout=8)
        assert proc.returncode == 0 and sorted(output.split()) == ["1", "2"]
        assert ch.queue_declare(queue, passive=True).method.message_count == 0
        # 启用死信队列时，格式错误和业务异常的消息都应保留原始内容。
        if args:
            assert {
                ch.basic_get(queue + ".dead", auto_ack=True)[2] for _ in range(2)
            } == {b"bad", b'{"id":2}'}
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        conn.close()


def test_producers(monkeypatch):
    from conftest import root

    name = uid()

    config = {"bootstrap.servers": "127.0.0.1:19092"}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(name, 1, 1)])[name].result(10)
    # 直接调用仓库中的生产脚本，再用独立客户端核对消息内容。
    kafka = load(root / "04 基于Kafka的爬虫模板/00 任务推送.py")
    kafka.topic = name
    kafka.main()
    consumer = Consumer({**config, "group.id": uid()})
    try:
        consumer.assign([TopicPartition(name, 0, 0)])
        assert json.loads(consumer.poll(5).value())["url"] == "https://example.com"
    finally:
        consumer.close()
    conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
    try:
        ch = conn.channel()
        ch.queue_declare(name, durable=True)
        rabbit = load(root / "05 基于RabbitMQ的爬虫模板/00 任务推送.py")
        rabbit.queue = name
        rabbit.main()
        assert (
            json.loads(ch.basic_get(name, auto_ack=True)[2])["url"]
            == "https://example.com"
        )
    finally:
        conn.close()


@pytest.mark.parametrize("path", [p for p in paths(4) if "多线程" in p.name])
@pytest.mark.parametrize("prior", [1, 0], ids=["restart", "first-task"])
def test_thread_restart(path, prior, tmp_path):
    """同一分区后面的任务不能越过尚未处理完成的消息。"""
    config = {"bootstrap.servers": "127.0.0.1:19092"}
    topic, group = uid(), uid()
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 2, 1)])[topic].result(10)
    producer = Producer(config)
    reader = Consumer(
        {
            **config,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    partitions = [TopicPartition(topic, i) for i in range(2)]

    # 查询服务端保存的消费组位点。列表下标对应分区号，负值表示尚无有效提交。
    def offsets():
        return [p.offset for p in reader.committed(partitions, timeout=4)]

    def until(predicate):
        for _ in range(150):
            if predicate():
                return
            time.sleep(0.1)
        pytest.fail("未在预期时间内完成分区分配或提交")

    code = """
import sys,importlib.util,threading
from pathlib import Path
spec=importlib.util.spec_from_file_location("demo",sys.argv[1])
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
real=m.Consumer
m.Consumer=lambda conf:real({**conf,"session.timeout.ms":6500,"heartbeat.interval.ms":1500})
m.Spider.task_topic=sys.argv[2]
m.Spider.group_id=sys.argv[3]
spider=m.Spider()
def process(self,task):
    Path(sys.argv[4],str(task)).write_text(str(threading.get_ident()))
    if task==1:
        sys.stdin.readline()
m.Spider.process=process
spider.run(thread_count=2)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(path), topic, group, str(tmp_path)],
        stdin=subprocess.PIPE,
    )
    try:

        def assigned():
            groups = admin.list_consumer_groups().result(5).valid
            if not any(g.group_id == group for g in groups):
                return False
            members = admin.describe_consumer_groups([group])[group].result(5).members
            return len(members) == 2 and all(
                m.assignment and len(m.assignment.topic_partitions) == 1
                for m in members
            )

        # 等两个线程各自分到一个分区，再发送消息，排除初次分配对处理顺序的影响。
        until(assigned)
        # 分区 1 卡住任务 1，任务 2 不能越过它。另测首次提交前宕机。
        producer.produce(topic, "0", partition=0)
        if prior:
            producer.produce(topic, "10", partition=1)
        for task in ["1", "2"]:
            producer.produce(topic, task, partition=1)
        assert producer.flush(5) == 0
        until(lambda: offsets()[0] == 1 and (tmp_path / "1").exists())
        assert (tmp_path / "0").read_text() != (tmp_path / "1").read_text()
        # 子进程把线程编号写入文件后阻塞在任务 1。此时检查分区 1 的进度是否停在原处。
        before = offsets()[1]
        assert before == 1 if prior else before < 0
        time.sleep(0.3)
        assert not (tmp_path / "2").exists()
        if prior:
            proc.send_signal(signal.SIGINT)
            time.sleep(0.5)
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
        else:
            proc.kill()
        proc.wait(5)
        assert offsets()[1] == before
        # 用相同的组名接替已停止的进程，验证任务 1 和 2 都能按顺序重新取到。
        reader.subscribe([topic])
        msg = reader.poll(15)
        assert msg and not msg.error() and msg.partition() == 1 and msg.value() == b"1"
        reader.commit(message=msg, asynchronous=False)
        assert offsets() == [1, prior + 1]
        last = reader.poll(10)
        assert last and last.partition() == 1 and last.value() == b"2"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        proc.stdin.close()
        reader.close()
