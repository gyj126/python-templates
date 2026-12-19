import asyncio
import json
import os

import aio_pika
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    queue = "example_dlx"
    failed = "example_dlx.dead"
    exchange = "example_dlx.dlx"

    async def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    async def execute_task(self, queue):
        async with queue.iterator() as messages:
            async for msg in messages:
                try:
                    await self.process(json.loads(msg.body))
                except Exception:
                    logger.exception("任务失败")
                    await msg.reject(requeue=False)
                else:
                    await msg.ack()

    async def run(self, coroutine_count: int):
        if coroutine_count < 1:
            raise ValueError("协程数量必须大于 0")
        async with await aio_pika.connect(os.environ["AMQP_URL"]) as conn:
            ch = await conn.channel()
            await ch.set_qos(prefetch_count=1)  # 每个消费者一次处理一条消息
            exchange = await ch.declare_exchange(self.exchange, "direct", durable=True)
            failed = await ch.declare_queue(self.failed, durable=True)
            await failed.bind(exchange, routing_key=self.failed)
            queue = await ch.declare_queue(
                self.queue,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": self.exchange,
                    "x-dead-letter-routing-key": self.failed,
                },
            )
            async with asyncio.TaskGroup() as group:
                for _ in range(coroutine_count):
                    group.create_task(self.execute_task(queue))


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run(coroutine_count=2))
