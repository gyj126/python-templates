import json
import os
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    workers = 4

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    def handle_message(self, msg):
        if msg.error():
            raise KafkaException(msg.error())
        try:
            self.process(json.loads(msg.value()))
        except Exception:
            logger.exception("任务失败")

    @logger.catch(reraise=True)
    def run(self):
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        consumer = Consumer(
            {
                "bootstrap.servers": servers,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe([self.task_topic])
        while True:
            msg = consumer.poll(1)
            if msg is not None:
                self.handle_message(msg)
                consumer.commit(message=msg, asynchronous=False)


def main():
    with ThreadPoolExecutor(max_workers=Spider.workers) as pool:
        for _ in range(Spider.workers):
            pool.submit(Spider().run)


if __name__ == "__main__":
    main()
