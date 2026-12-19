import json
import os
import time

import pika
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    queue = "example_plain"

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    def handle_message(self, ch, method, properties, body):
        try:
            self.process(json.loads(body))
        except Exception:
            logger.exception("任务失败")
            ch.basic_reject(method.delivery_tag, requeue=False)
        else:
            ch.basic_ack(method.delivery_tag)

    def run(self):
        conn = pika.Connection(pika.URLParameters(os.environ["AMQP_URL"]))
        try:
            ch = conn.channel()
            ch.queue_declare(self.queue, durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(self.queue, self.handle_message)
            while ch.is_open:
                time.sleep(1)
        finally:
            conn.close()


if __name__ == "__main__":
    spider = Spider()
    spider.run()
