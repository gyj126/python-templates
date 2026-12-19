import asyncio
import json
import os

from confluent_kafka import KafkaException
from confluent_kafka.aio import AIOConsumer as Consumer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"

    def __init__(self, group_id="example_group_id"):
        self.group_id = group_id

    async def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    async def handle_message(self, msg):
        if msg.error():
            raise KafkaException(msg.error())
        try:
            await self.process(json.loads(msg.value()))
        except Exception:
            logger.exception("任务失败")

    async def run(self):
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        self.consumer = Consumer(
            {
                "bootstrap.servers": servers,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        try:
            await self.consumer.subscribe([self.task_topic])
            while True:
                msg = await self.consumer.poll(1)
                if msg is not None:
                    await self.handle_message(msg)
                    await self.consumer.commit(message=msg, asynchronous=False)
        finally:
            await self.consumer.close()


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run())
