# Kafka aiokafka 多协程消费示例。先启动 Kafka，再用模板根目录的 00 任务推送.py 发送一条任务。
# 业务失败会把原因写入 error_message，再把任务发送到失败主题。
# 从文件底部的 spider.run() 开始阅读。接入自己的业务时先改 process()。

import asyncio
import json
import os
from typing import ClassVar

from aiokafka import AIOKafkaConsumer as Consumer
from aiokafka import AIOKafkaProducer, TopicPartition
from dotenv import load_dotenv
from loguru import logger

# 在 .env 填写 KAFKA_BOOTSTRAP_SERVERS，例如 127.0.0.1:19092。
load_dotenv()


class BaseSpider:
    # 这里只声明类型，具体值由文件末尾的爬虫子类指定。
    task_topic: ClassVar[str]
    group_id: ClassVar[str]
    failed_topic: ClassVar[str]

    async def process(self, task: dict):
        raise NotImplementedError

    async def execute_task(self):
        # 每个协程独立建立连接。外层循环负责重连，内层循环逐条消费。
        while True:
            try:
                servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
                consumer = Consumer(
                    self.task_topic,
                    bootstrap_servers=servers,
                    group_id=self.group_id,
                    # 仅在没有有效位点时从最早可用消息开始，正常重启会沿用已提交的进度。
                    auto_offset_reset="earliest",
                    # 手动控制提交时机，避免慢任务还在执行时就提前记录进度。
                    enable_auto_commit=False,
                )
                async with (
                    consumer,
                    AIOKafkaProducer(bootstrap_servers=servers) as producer,
                ):
                    while True:
                        # getone 等待一条消息，处理并提交后才取下一条。
                        msg = await consumer.getone()
                        task = json.loads(msg.value)
                        try:
                            # 这里只处理业务异常。调试时可在 process 中抛出 ValueError，观察下方的失败路径。
                            await self.process(task)
                        except Exception as exc:
                            # 保留当前任务的字段，补上这一次的失败原因。相同字段在重试时会被覆盖。
                            logger.exception("任务失败")
                            task["error_message"] = str(exc)
                            # 等待 Kafka 确认失败消息后才标记任务完成。此接口接收字节，因此先把 JSON 编码成 UTF-8。
                            await producer.send_and_wait(
                                self.failed_topic,
                                key=msg.key,
                                value=json.dumps(task, ensure_ascii=False).encode(),
                            )
                        # 只提交当前分区的下一条位置。提交前中断时，这条消息可能会再次投递。
                        partition = TopicPartition(msg.topic, msg.partition)
                        await consumer.commit({partition: msg.offset + 1})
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

    async def process(self, task: dict):
        # 在这里写异步爬虫逻辑
        # 例如生产脚本发送 {"url": "https://example.com"}，这里用 task["url"] 取网址。
        # 业务失败时抛出异常，让外层处理。写数据库时可用任务 ID 去重，避免重复写入。
        logger.info("处理任务 {}", task)


if __name__ == "__main__":
    spider = Spider()
    # asyncio.run 启动事件循环。传 1 可串行处理；增大参数前先确认目标服务能承受并发量。
    asyncio.run(spider.run(coroutine_count=2))
