import json
import os
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    failed_topic = "example_failed"
    workers = 4

    def __init__(self):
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

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    def handle(self, msg):
        if msg.error():
            raise KafkaException(msg.error())
        try:
            self.process(json.loads(msg.value()))
        except Exception:
            logger.exception("任务失败")
            # 原样转发，等待投递成功后再提交消费位点
            errors = []
            self.producer.produce(
                self.failed_topic,
                key=msg.key(),
                value=msg.value(),
                on_delivery=lambda err, _: errors.append(err),
            )
            self.producer.flush()
            if errors[0]:
                raise KafkaException(errors[0])

    def run(self):
        try:
            self.consumer.subscribe([self.task_topic])
            with ThreadPoolExecutor(self.workers) as pool:
                while True:
                    batch = self.consumer.consume(self.workers, timeout=1)
                    list(pool.map(self.handle, batch))
                    # 整批完成后按消费顺序提交
                    for msg in batch:
                        self.consumer.commit(message=msg, asynchronous=False)
        finally:
            self.consumer.close()


if __name__ == "__main__":
    Spider().run()
