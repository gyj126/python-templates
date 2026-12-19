# RabbitMQ 多协程消费示例。先启动此脚本创建队列，再运行 examples/send_rabbit.py。
# 默认使用 example_plain。业务失败后消息会被丢弃，排查失败任务可改用同目录的 02 版。

import asyncio
import json
import os

import aio_pika
from dotenv import load_dotenv
from loguru import logger

# AMQP_URL 由 .env 提供，包含服务地址和登录信息。示例末尾的 %2F 表示默认虚拟主机 /。
load_dotenv()


class Spider:
    # 这个名字标识任务队列。生产者与消费者必须使用同一个队列名。
    queue = "example_plain"

    async def process(self, data: dict):
        # 在这里写爬虫逻辑
        # 收到的是解析后的字典，例如 data["url"]。需要标记失败时抛出异常，避免被当成成功确认。
        logger.info("处理任务 {}", data)

    async def execute_task(self, queue):
        # 每个协程单独订阅同一个队列。异步迭代在没消息时让出执行权，等待下一次投递。
        async with queue.iterator() as messages:
            async for msg in messages:
                try:
                    # 用 await 等待异步任务，完成后才向 RabbitMQ 确认。不要在这里调用阻塞式网络接口。
                    await self.process(json.loads(msg.body))
                except Exception:
                    logger.exception("任务失败")
                    # 拒绝且不重新入队。这里没有配置死信队列，失败消息将被丢弃。
                    await msg.reject(requeue=False)
                else:
                    # 只在处理成功后确认。若处理完但确认前断线，消息可能再次投递，业务写入应能去重。
                    await msg.ack()

    async def run(self, coroutine_count: int):
        if coroutine_count < 1:
            raise ValueError("协程数量必须大于 0")
        async with await aio_pika.connect(os.environ["AMQP_URL"]) as conn:
            # 通道用于声明队列和接收投递。连接退出时由外层 async with 负责关闭。
            ch = await conn.channel()
            # 这里按订阅者限制预取量。多个协程各自接收一条，可以并行等待网络响应。
            await ch.set_qos(prefetch_count=1)  # 每个消费者一次处理一条消息
            # 队列是消息的存放位置。durable 让队列定义能在服务重启后保留。
            queue = await ch.declare_queue(self.queue, durable=True)
            async with asyncio.TaskGroup() as group:
                for _ in range(coroutine_count):
                    # 每次创建一个长期消费任务。TaskGroup 负责等待子任务并传播未处理的异常。
                    group.create_task(self.execute_task(queue))


if __name__ == "__main__":
    spider = Spider()
    # 传 1 可以串行消费，增加数量时要考虑数据库和目标网站的并发承受能力。
    asyncio.run(spider.run(coroutine_count=2))
