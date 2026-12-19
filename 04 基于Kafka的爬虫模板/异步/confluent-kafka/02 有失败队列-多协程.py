# Kafka confluent-kafka 多协程消费示例。先启动 Kafka，再用模板根目录的 00 任务推送.py 发送一条任务。
# 业务失败会把原因写入 error_message，再把任务发送到失败主题。
# 从文件底部的 spider.run() 开始阅读。接入自己的业务时先改 process()。

import asyncio
import json
import os
from typing import ClassVar

from confluent_kafka import KafkaException
from confluent_kafka.aio import AIOConsumer as Consumer
from confluent_kafka.aio import AIOProducer
from dotenv import load_dotenv
from loguru import logger

# 在 .env 填写 KAFKA_BOOTSTRAP_SERVERS，例如 127.0.0.1:19092。
load_dotenv()


class BaseSpider:
    # 这里只声明类型，具体值由文件末尾的爬虫子类指定。
    task_topic: ClassVar[str]
    group_id: ClassVar[str]
    failed_topic: ClassVar[str]

    async def process(self, data: dict):
        raise NotImplementedError

    async def execute_task(self):
        # 每个协程独立建立连接。外层循环负责重连，内层循环逐条消费。
        while True:
            try:
                servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
                consumer = Consumer(
                    {
                        "bootstrap.servers": servers,
                        "group.id": self.group_id,
                        # 没有有效的已提交位点时从最早可用消息开始，有进度时继续上次的位置。
                        "auto.offset.reset": "earliest",
                        # 关闭自动提交，防止业务还没完成就把进度记到 Kafka。
                        "enable.auto.commit": False,
                    }
                )
                async with (
                    consumer,
                    AIOProducer({"bootstrap.servers": servers}) as producer,
                ):
                    await consumer.subscribe([self.task_topic])
                    while True:
                        # poll 最多等待 1 秒，没有收到消息时继续轮询。
                        msg = await consumer.poll(1)
                        if msg is None:
                            continue
                        if msg.error():
                            raise KafkaException(msg.error())
                        data = json.loads(msg.value())
                        try:
                            # 这里只处理业务异常。调试时可在 process 中抛出 ValueError，观察下方的失败路径。
                            await self.process(data)
                        except Exception as exc:
                            # 保留当前任务的字段，补上这一次的失败原因。相同字段在重试时会被覆盖。
                            logger.exception("任务失败")
                            data["error_message"] = str(exc)
                            # 第一次 await 将消息交给异步生产者，返回代表投递结果的 Future。
                            receipt = await producer.produce(
                                self.failed_topic,
                                key=msg.key(),
                                value=json.dumps(data, ensure_ascii=False).encode(),
                            )
                            # 第二次 await 等待实际投递结果。失败时跳过提交，由外层循环重连。
                            await receipt
                        # 只提交当前分区的下一条位置。提交前中断时，这条消息可能会再次投递。
                        await consumer.commit(message=msg, asynchronous=False)
            except Exception:
                # 离开 async with 后旧连接已关闭。只暂停当前协程，其他协程仍能运行。
                logger.exception("消费者异常，3 秒后重新连接")
                await asyncio.sleep(3)

    async def run(self, coroutine_count: int):
        # 同组消费者分摊分区。若只有 2 个分区，启动 8 个协程也只有 2 个能分到任务。
        async with asyncio.TaskGroup() as group:
            for _ in range(coroutine_count):
                group.create_task(self.execute_task())


class Spider(BaseSpider):
    # Topic 是消息的目的地。任务主题要与生产脚本一致，失败主题应与任务主题分开。
    task_topic = "example_task"
    # 同组消费者分摊分区，也共用消费进度。更换组名会使用另一套进度。
    group_id = "example_group_id"
    failed_topic = "example_failed"

    async def process(self, data: dict):
        # 在这里写异步爬虫逻辑
        # 例如生产脚本发送 {"url": "https://example.com"}，这里用 data["url"] 取网址。
        # 业务失败时抛出异常，让外层处理。写数据库时可用任务 ID 去重，避免重复写入。
        logger.info("处理任务 {}", data)


if __name__ == "__main__":
    spider = Spider()
    # asyncio.run 启动事件循环。传 1 可串行处理；增大参数前先确认目标服务能承受并发量。
    asyncio.run(spider.run(coroutine_count=2))
