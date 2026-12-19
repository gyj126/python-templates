# Kafka aiokafka 多协程消费示例。先启动 Kafka，再用 examples/send_kafka.py 发送一条任务。
# 业务失败只记录日志，随后提交位点。要保留失败任务，请选同目录的 02 版。
# 从文件底部的 spider.run() 开始阅读。接入自己的业务时先改 process()。

import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer as Consumer
from dotenv import load_dotenv
from loguru import logger

# 在 .env 填写 KAFKA_BOOTSTRAP_SERVERS，例如 127.0.0.1:19092。
load_dotenv()


class Spider:
    # Topic 是消息的目的地。这里的名字要与生产脚本里的 topic 一致。
    task_topic = "example_task"
    # 同组消费者分摊分区，也共用消费进度。更换组名会使用另一套进度。
    group_id = "example_group_id"

    async def process(self, data: dict):
        # 在这里写异步爬虫逻辑
        # 例如生产脚本发送 {"url": "https://example.com"}，这里用 data["url"] 取网址。
        # 业务失败时抛出异常，让外层处理。写数据库时可用任务 ID 去重，避免重复写入。
        logger.info("处理任务 {}", data)

    # 每个协程反复取一条任务处理。耗时的网络操作应使用 await，以便其他协程继续运行。
    async def execute_task(self, inbox):
        while True:
            # 队列为空时挂起当前协程，等 run() 放入新消息后再继续。
            msg = await inbox.get()
            # JSON 正文解析成字典后交给 process。解析异常会从当前协程向外传播。
            data = json.loads(msg.value)
            try:
                # 这里只处理业务异常。调试时可在 process 中抛出 ValueError，观察下方的失败路径。
                await self.process(data)
            except Exception:
                # 记录异常和调用栈。此分支随后仍会推进消费进度，失败任务不会自动重试。
                logger.exception("任务失败")
            # 每取出一条消息就要配对通知一次完成。这里只更新本地计数，Kafka 位点由 run() 提交。
            inbox.task_done()

    async def run(self, coroutine_count: int):
        if coroutine_count < 1:
            raise ValueError("协程数量必须大于 0")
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
        # 这个内存队列连接拉取消息的协程和业务协程。每批最多放入 coroutine_count 条。
        inbox = asyncio.Queue()
        # 在事件循环里管理客户端和工作协程。未捕获的子任务异常会让 TaskGroup 取消其他任务。
        async with consumer, asyncio.TaskGroup() as group:
            for _ in range(coroutine_count):
                # 启动常驻协程，等待下一批时仍然复用它们。这里没有给每条消息创建新线程。
                group.create_task(self.execute_task(inbox))

            while True:
                # aiokafka 按分区返回多组消息。超时参数单位是毫秒，max_records 限制整批总条数。
                batch = await consumer.getmany(
                    timeout_ms=1000, max_records=coroutine_count
                )
                if not batch:
                    continue
                for messages in batch.values():
                    for msg in messages:
                        await inbox.put(msg)
                # 整批完成再提交，避免跳过同一分区中较慢的任务。
                # 若先完成偏移量 11 的消息，也必须等较慢的 10 完成，才可推进到 12。
                await inbox.join()
                # 业务成功但提交前进程退出时，重启后可能再处理同一批消息，写入操作要能去重。
                await consumer.commit()


if __name__ == "__main__":
    spider = Spider()
    # asyncio.run 启动事件循环。传 1 可串行处理；增大参数前先确认目标服务能承受并发量。
    asyncio.run(spider.run(coroutine_count=2))
