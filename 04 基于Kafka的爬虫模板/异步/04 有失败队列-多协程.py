import asyncio
import json
import os

from confluent_kafka import KafkaException
from confluent_kafka.aio import AIOConsumer as Consumer
from confluent_kafka.aio import AIOProducer as Producer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    failed_topic = "example_failed"

    async def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    async def handle_message(self, msg):
        if msg.error():
            raise KafkaException(msg.error())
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

    async def run(self, thread_count: int):
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        self.consumer = Consumer(
            {
                "bootstrap.servers": servers,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.producer = Producer({"bootstrap.servers": servers})

        try:
            await self.consumer.subscribe([self.task_topic])
            while True:
                batch = await self.consumer.consume(thread_count, timeout=1)
                async with asyncio.TaskGroup() as group:
                    for msg in batch:
                        group.create_task(self.handle_message(msg))
                # 整批完成后按消费顺序提交
                for msg in batch:
                    await self.consumer.commit(message=msg, asynchronous=False)
        finally:
            await self.consumer.close()
            await self.producer.close()


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run(thread_count=2))
