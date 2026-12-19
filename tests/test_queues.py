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
    for value in [b'{"id":1}', b'{"id":2}', b'{"id":4,"error_message":"old"}']:
        producer.produce(topic, value, key=b"key")
    assert producer.flush(10) == 0
    seen = []

    def process(data):
        seen.append(data["id"])
        if data["id"] == 2:
            raise ValueError("页面解析失败")
        if data["id"] == 4:
            raise TimeoutError("请求超时")

    class Done(BaseException):
        pass

    async def run(n):
        class TestConsumer(real_consumer):
            async def commit(self, **kwargs):
                await super().commit(**kwargs)
                if len(seen) == expected_count:
                    raise Done

        started = set()
        spider = module.Spider()
        original = spider.execute_task

        async def track(inbox):
            started.add(asyncio.current_task())
            await original(inbox)

        expected_count = len(seen) + n
        monkeypatch.setattr(module, "Consumer", TestConsumer)
        spider.execute_task = track

        async def async_process(data):
            await asyncio.sleep(0.05)
            process(data)

        spider.process = async_process
        try:
            await spider.run(coroutine_count=concurrency)
        except* Done:
            pass
        assert len(started) == concurrency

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
        assert c.committed([TopicPartition(topic, 0)], timeout=5)[0].offset == 3
        expected = 2 if "有失败" in path.name else 0
        assert (
            c.get_watermark_offsets(TopicPartition(failed, 0), timeout=5)[1] == expected
        )
        if expected:
            c.assign([TopicPartition(failed, 0, 0)])
            messages = c.consume(2, timeout=5)
            assert len(messages) == 2 and all(m.key() == b"key" for m in messages)
            failures = [json.loads(m.value()) for m in messages]
            assert {"id": 2, "error_message": "页面解析失败"} in failures
            assert {"id": 4, "error_message": "请求超时"} in failures
        producer.produce(topic, b'{"id":3}')
        assert producer.flush(5) == 0
        consume(1)
        assert sorted(seen) == [1, 2, 3, 4]
    finally:
        c.close()


@pytest.mark.parametrize("path", paths(5))
def test_rabbit(path):
    queue = uid()
    code = """
import importlib.util,sys,asyncio
spec=importlib.util.spec_from_file_location("demo",sys.argv[1])
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
spider=module.Spider()
spider.queue=sys.argv[2]
spider.failed=spider.queue+".dead"
spider.exchange=spider.queue+".dlx"
def process(data):
    print(data["id"],flush=True)
    if data["id"]==2:
        raise ValueError("demo")
async def task(data):
    process(data)
try:
    if asyncio.iscoroutinefunction(spider.run):
        spider.process=task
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
    kafka = load(root / "examples/send_kafka.py")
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
        rabbit = load(root / "examples/send_rabbit.py")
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
def process(self,data):
    Path(sys.argv[4],str(data)).write_text(str(threading.get_ident()))
    if data==1:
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

        until(assigned)
        # 分区 1 卡住任务 1，任务 2 不能越过它。另测首次提交前宕机。
        producer.produce(topic, "0", partition=0)
        if prior:
            producer.produce(topic, "10", partition=1)
        for data in ["1", "2"]:
            producer.produce(topic, data, partition=1)
        assert producer.flush(5) == 0
        until(lambda: offsets()[0] == 1 and (tmp_path / "1").exists())
        assert (tmp_path / "0").read_text() != (tmp_path / "1").read_text()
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
