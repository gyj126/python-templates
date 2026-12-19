import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)

HOST = "127.0.0.1"
registry = CollectorRegistry()
tasks = Counter("spider_tasks", "处理任务数", ["spider", "status"], registry=registry)

active = Gauge("spider_active", "正在处理的任务数", ["spider"], registry=registry)
duration = Histogram(
    "spider_duration_seconds", "任务耗时", ["spider"], registry=registry
)


def exacute_task(task):
    # 上下文退出时自动记录耗时并恢复并发计数
    with active.labels("demo").track_inprogress(), duration.labels("demo").time():
        try:
            result = task()
        except Exception:
            tasks.labels("demo", "failure").inc()
            raise
        tasks.labels("demo", "success").inc()
        return result


def serve():
    return start_http_server(18080, addr=HOST, registry=registry)


def run(thread_count: int):
    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        list(pool.map(exacute_task, [lambda: time.sleep(0.05)] * 8))


if __name__ == "__main__":
    serve()
    run(thread_count=2)
    Event().wait()
