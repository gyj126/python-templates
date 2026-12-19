# Kafka 同步线程消费示例。先启动 Kafka，再用模板根目录的 00 任务推送.py 发送一条任务。
# 业务失败会把原因写入 error_message，再把任务发送到失败主题。
# 从文件底部的 spider.run() 开始阅读。接入自己的业务时先改 process()。

import json
import os
from concurrent.futures import ThreadPoolExecutor
from time import sleep
from typing import ClassVar

from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv
from loguru import logger

# 在 .env 填写 KAFKA_BOOTSTRAP_SERVERS，例如 127.0.0.1:19092。
load_dotenv()


# Kafka 会在投递结束后调用这个函数。err 为 None 表示成功，抛出异常可阻止后续提交。
def on_delivery(err, msg):
    if err:
        raise KafkaException(err)


class BaseSpider:
    # 这里只声明类型，具体值由文件末尾的爬虫子类指定。
    task_topic: ClassVar[str]
    group_id: ClassVar[str]
    failed_topic: ClassVar[str]

    def process(self, task: dict):
        raise NotImplementedError

    # 线程池给每个工作线程分配一个长期任务。外层循环负责重连，内层循环逐条取消息。
    def execute_task(self):
        while True:
            try:
                servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
                config = {
                    "bootstrap.servers": servers,
                    "group.id": self.group_id,
                    # 没有有效的已提交位点时从最早可用消息开始，有进度时继续上次的位置。
                    "auto.offset.reset": "earliest",
                    # 关闭自动提交，防止业务还没完成就把进度记到 Kafka。
                    "enable.auto.commit": False,
                }
                # Consumer 在当前线程里创建。离开 with 时自动关闭，重试时再创建新实例。
                with Consumer(config) as consumer:
                    producer = Producer({"bootstrap.servers": servers})
                    consumer.subscribe([self.task_topic])
                    while True:
                        # 最多等 1 秒。返回 None 表示这次没拿到消息，继续轮询即可。
                        msg = consumer.poll(1)
                        if msg is None:
                            continue
                        # 先检查 Kafka 返回的错误，避免把错误事件当成正常任务。
                        if msg.error():
                            raise KafkaException(msg.error())
                        # 约定消息正文是 JSON 对象。解析在业务 try 之前，格式错误会传给外层。
                        task = json.loads(msg.value())
                        try:
                            self.process(task)
                        except Exception as exc:
                            # 保留当前任务的字段，补上这一次的失败原因。相同字段在重试时会被覆盖。
                            logger.exception("任务失败")
                            task["error_message"] = str(exc)
                            # produce 先把消息放入本地发送队列。保留 key，便于关联同一任务的记录。
                            producer.produce(
                                self.failed_topic,
                                key=msg.key(),
                                value=json.dumps(task, ensure_ascii=False),
                                on_delivery=on_delivery,
                            )
                            # flush 等待投递结束并触发回调。若回调抛出异常，就不会执行下面的 commit。
                            producer.flush()
                        # 提交的是该分区下一条消息的位置。例如处理完偏移量 10，记录的位点是 11。
                        # 业务已完成但提交前进程退出时，重启后可能再次收到这条消息。
                        consumer.commit(message=msg, asynchronous=False)
            except Exception:
                logger.exception("消费者异常，3 秒后重启")
                # 只暂停当前消费线程，避免持续故障时频繁重连。永久阻塞的网络操作仍需要设置超时。
                sleep(3)

    def run(self, thread_count: int):
        # 同组内一个分区同时只分给一个消费者。线程数超过分区数时，会有线程空闲。
        with ThreadPoolExecutor(max_workers=thread_count) as pool:
            for _ in range(thread_count):
                # 传入方法本身，由线程池调用。这里写成 self.execute_task() 会在主线程立即执行。
                pool.submit(self.execute_task)


class Spider(BaseSpider):
    # Topic 是消息的目的地。任务主题要与生产脚本一致，失败主题应与任务主题分开。
    task_topic = "example_task"
    # 同组消费者分摊分区，也共用消费进度。更换组名会使用另一套进度。
    group_id = "example_group_id"
    failed_topic = "example_failed"

    def process(self, task: dict):
        # 在这里写爬虫逻辑
        # 例如生产脚本发送 {"url": "https://example.com"}，这里用 task["url"] 取网址。
        # 业务失败时抛出异常，让外层处理。写数据库时可用任务 ID 去重，避免重复写入。
        logger.info("处理任务 {}", task)


if __name__ == "__main__":
    spider = Spider()
    # 传 1 就是单线程。运行中的长期任务会让线程池等待，手动中断可能需要再次按 Ctrl+C。
    spider.run(thread_count=2)
