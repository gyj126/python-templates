import asyncio
import json
import os

import aio_pika
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    queue = "example_plain"

    def __init__(self, workers=4):
        self.workers = workers

    async def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    async def handle_message(self, msg):
        try:
            await self.process(json.loads(msg.body))
        except Exception:
            logger.exception("任务失败")
            await msg.reject(requeue=False)
        else:
            await msg.ack()

    async def run(self):
        async with await aio_pika.connect(os.environ["AMQP_URL"]) as conn:
            ch = await conn.channel()
            await ch.set_qos(prefetch_count=self.workers)
            queue = await ch.declare_queue(self.queue, durable=True)
            await queue.consume(self.handle_message)
            await conn.closed()


if __name__ == "__main__":
    spider = Spider()
    asyncio.run(spider.run())
