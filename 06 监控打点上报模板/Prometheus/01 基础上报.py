from threading import Event

from prometheus_client import (
    CollectorRegistry,
    Counter,
    start_http_server,
)

HOST = "127.0.0.1"
registry = CollectorRegistry()
tasks = Counter("spider_tasks", "处理任务数", ["spider", "status"], registry=registry)


def serve():
    return start_http_server(18080, addr=HOST, registry=registry)


def sample():
    tasks.labels("demo", "success").inc()


if __name__ == "__main__":
    serve()
    sample()
    Event().wait()
