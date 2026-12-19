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
    failed_topic = "example_failed"

    def __init__(self, group_id="example_group_id", workers=4):
        self.group_id = group_id
        self.workers = workers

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
            # 原样转发，等待投递成功后再提交消费位点
            receipt = await self.producer.produce(
                self.failed_topic, key=msg.key(), value=msg.value()
            )
            await receipt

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
        self.producer = Producer({"bootstrap.servers": servers})

        try:
            await self.consumer.subscribe([self.task_topic])
            while True:
                batch = await self.consumer.consume(self.workers, timeout=1)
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
    asyncio.run(spider.run())
