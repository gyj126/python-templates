import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pika
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    queue = "example_dlx"
    failed = "example_dlx.dead"
    exchange = "example_dlx.dlx"

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    @logger.catch(reraise=True)
    def exacute_task(self, ch, method, properties, body):
        try:
            self.process(json.loads(body))
        except Exception:
            logger.exception("任务失败")
            ch.basic_reject(method.delivery_tag, requeue=False)
        else:
            ch.basic_ack(method.delivery_tag)

    def run(self, thread_count: int):
        conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
        try:
            ch = conn.channel()
            ch.exchange_declare(self.exchange, "direct", durable=True)
            ch.queue_declare(self.failed, durable=True)
            ch.queue_bind(self.failed, self.exchange, routing_key=self.failed)
            ch.queue_declare(
                self.queue,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": self.exchange,
                    "x-dead-letter-routing-key": self.failed,
                },
            )
            ch.basic_qos(prefetch_count=thread_count)
            with ThreadPoolExecutor(max_workers=thread_count) as pool:
                ch.basic_consume(
                    self.queue, lambda *args: pool.submit(self.exacute_task, *args)
                )
                while ch.is_open:
                    time.sleep(1)
        finally:
            conn.close()


if __name__ == "__main__":
    spider = Spider()
    spider.run(thread_count=2)
