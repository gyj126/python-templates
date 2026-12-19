import json
import os
from concurrent.futures import ThreadPoolExecutor
from time import sleep

from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


class Spider:
    task_topic = "example_task"
    group_id = "example_group_id"
    failed_topic = "example_failed"

    def process(self, data: dict):
        # 在这里写爬虫逻辑
        logger.info("处理任务 {}", data)

    def execute_task(self):
        while True:
            try:
                servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
                config = {
                    "bootstrap.servers": servers,
                    "group.id": self.group_id,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                }
                with Consumer(config) as consumer:
                    producer = Producer({"bootstrap.servers": servers})
                    consumer.subscribe([self.task_topic])
                    while True:
                        msg = consumer.poll(1)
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
                            producer.produce(
                                self.failed_topic,
                                key=msg.key(),
                                value=json.dumps(data, ensure_ascii=False).encode(),
                                on_delivery=lambda err, _: errors.append(err),
                            )
                            producer.flush()
                            if errors[0]:
                                raise KafkaException(errors[0])
                        consumer.commit(message=msg, asynchronous=False)
            except Exception:
                logger.exception("消费者异常，3 秒后重启")
                sleep(3)

    def run(self, thread_count: int):
        with ThreadPoolExecutor(max_workers=thread_count) as pool:
            for _ in range(thread_count):
                pool.submit(self.execute_task)


if __name__ == "__main__":
    spider = Spider()
    spider.run(thread_count=2)
