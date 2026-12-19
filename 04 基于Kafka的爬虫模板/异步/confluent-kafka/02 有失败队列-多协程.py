import asyncio
import json
import os

from confluent_kafka import KafkaException
from confluent_kafka.aio import AIOConsumer as Consumer
from confluent_kafka.aio import AIOProducer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    failed_topic = "example_failed"

    async def process(self, data: dict):
        # 在这里写异步爬虫逻辑
        logger.info("处理任务 {}", data)

    async def execute_task(self, inbox):
        while True:
            msg = await inbox.get()
            data = json.loads(msg.value())
            try:
                await self.process(data)
            except Exception as exc:
                logger.exception("任务失败")
                data["error_message"] = str(exc)
                receipt = await self.producer.produce(
                    self.failed_topic,
                    key=msg.key(),
                    value=json.dumps(data, ensure_ascii=False).encode(),
                )
                await receipt
            inbox.task_done()

    async def run(self, coroutine_count: int):
        if coroutine_count < 1:
            raise ValueError("协程数量必须大于 0")
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        consumer = Consumer(
            {
                "bootstrap.servers": servers,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.producer = AIOProducer({"bootstrap.servers": servers})
        inbox = asyncio.Queue()
        async with consumer, self.producer, asyncio.TaskGroup() as group:
            await consumer.subscribe([self.task_topic])
            for _ in range(coroutine_count):
                group.create_task(self.execute_task(inbox))

            while True:
                batch = await consumer.consume(coroutine_count, timeout=1)
                if not batch:
                    continue
                for msg in batch:
                    if msg.error():
                        raise KafkaException(msg.error())
                    await inbox.put(msg)
                # 整批完成再提交，避免跳过同一分区中较慢的任务。
                await inbox.join()
                await consumer.commit(asynchronous=False)


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run(coroutine_count=2))
