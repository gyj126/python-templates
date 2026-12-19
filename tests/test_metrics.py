import json
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import pytest
from conftest import load, paths

pytestmark = pytest.mark.docker


@pytest.mark.parametrize("path", paths(6)[:3])
def test_influx(path):
    m = load(path)
    m.main()
    table, count = (
        ["heartbeat", "batch_tasks", "spider_tasks"][int(path.name[:2]) - 1],
        [1, 10, 1][int(path.name[:2]) - 1],
    )
    rows = m.query(f"SELECT * FROM {table} ORDER BY time DESC LIMIT {count}")
    assert len(rows) == count
    if count == 10:
        assert sorted(row["records"] for row in rows) == list(range(1, 11))
    if table == "spider_tasks":
        with pytest.raises(ValueError):
            m.run_task(lambda: int("oops"))
        assert (
            m.query("SELECT failure FROM spider_tasks ORDER BY time DESC LIMIT 1")[0][
                "failure"
            ]
            == 1
        )


@pytest.mark.parametrize("path", paths(6)[3:])
def test_prometheus(path, monkeypatch):
    m = load(path)
    m.HOST = "0.0.0.0"
    server, thread = m.serve()
    try:
        if path.name.startswith("02"):
            m.run(thread_count=2)
        else:
            m.sample()
        with urlopen("http://127.0.0.1:18080/metrics", timeout=3) as r:
            body = r.read()
        assert b"spider_tasks_total" in body
        if not path.name.startswith("01"):
            assert b"spider_duration_seconds_bucket" in body
            assert m.active.labels("demo")._value.get() == 0
        if path.name.startswith("03"):
            assert m.tasks.labels("demo", "failure")._value.get() == 1
        expected = 8 if path.name.startswith("02") else 1
        start = time.time()
        query = urlencode(
            {"query": 'spider_tasks_total{status="success",job="templates"}'}
        )
        for _ in range(30):
            with urlopen(
                "http://127.0.0.1:19090/api/v1/query?" + query, timeout=3
            ) as r:
                rows = json.load(r)["data"]["result"]
            if (
                rows
                and float(rows[0]["value"][1]) == expected
                and time.time() - start > 1.2
            ):
                return
            time.sleep(0.25)
        pytest.fail("Prometheus 未抓到预期数据，请检查 host.docker.internal")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
