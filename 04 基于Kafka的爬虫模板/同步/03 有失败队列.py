import json
import os

from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    failed_topic = "example_failed"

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

    def run(self):
        try:
            self.consumer.subscribe([self.task_topic])
            while True:
                msg = self.consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                data = json.loads(msg.value())
                try:
                    self.process(data)
                except Exception as exc:
                    logger.exception("任务失败")
                    data["error_message"] = str(exc)
                    errors = []
                    self.producer.produce(
                        self.failed_topic,
                        key=msg.key(),
                        value=json.dumps(data, ensure_ascii=False).encode(),
                        on_delivery=lambda err, _: errors.append(err),
                    )
                    self.producer.flush()
                    if errors[0]:
                        raise KafkaException(errors[0])
                self.consumer.commit(message=msg, asynchronous=False)
        finally:
            self.consumer.close()


if __name__ == "__main__":
    spider = Spider()
    spider.run()
