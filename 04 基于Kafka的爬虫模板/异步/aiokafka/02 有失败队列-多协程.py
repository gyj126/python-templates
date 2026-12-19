import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer as Consumer
from aiokafka import AIOKafkaProducer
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
            data = json.loads(msg.value)
            try:
                await self.process(data)
            except Exception as exc:
                logger.exception("任务失败")
                data["error_message"] = str(exc)
                await self.producer.send_and_wait(
                    self.failed_topic,
                    key=msg.key,
                    value=json.dumps(data, ensure_ascii=False).encode(),
                )
            inbox.task_done()

    async def run(self, coroutine_count: int):
        if coroutine_count < 1:
            raise ValueError("协程数量必须大于 0")
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        consumer = Consumer(
            self.task_topic,
            bootstrap_servers=servers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        self.producer = AIOKafkaProducer(bootstrap_servers=servers)
        inbox = asyncio.Queue()
        async with consumer, self.producer, asyncio.TaskGroup() as group:
            for _ in range(coroutine_count):
                group.create_task(self.execute_task(inbox))

            while True:
                batch = await consumer.getmany(
                    timeout_ms=1000, max_records=coroutine_count
                )
                if not batch:
                    continue
                for messages in batch.values():
                    for msg in messages:
                        await inbox.put(msg)
                # 整批完成再提交，避免跳过同一分区中较慢的任务。
                await inbox.join()
                await consumer.commit()


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run(coroutine_count=2))
