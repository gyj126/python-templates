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


def run_task(task):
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


def sample():
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(run_task, [lambda: time.sleep(0.05)] * 8))


if __name__ == "__main__":
    serve()
    sample()
    Event().wait()
