import json
import os
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from dotenv import load_dotenv

load_dotenv()
DATABASE = "templates"


def request(path, params, body=None):
    host = os.environ["INFLUX_URL"].rstrip("/")
    params["db"] = DATABASE
    req = Request(
        host + "/api/v3/" + path + "?" + urlencode(params),
        data=body,
        headers={
            "Authorization": "Bearer " + os.environ["INFLUX_TOKEN"],
            "Content-Type": "text/plain",
        },
    )
    with urlopen(req, timeout=10) as response:
        return response.read()


def write(lines):
    # 每行一个点，同一组标签使用不同的纳秒时间戳
    request("write_lp", {"precision": "nanosecond"}, ("\n".join(lines)).encode())


def query(sql):
    return json.loads(request("query_sql", {"q": sql, "format": "json"}))


def run_task(task, active=1):
    """用实际任务替换 task，active 表示采样时正在运行的任务数。"""
    start = time.perf_counter()
    ok = False
    try:
        result = task()
        ok = True
        return result
    finally:
        elapsed = time.perf_counter() - start
        status = "success" if ok else "failure"
        bucket = "fast" if elapsed < 1 else "slow"
        line = f"spider_tasks,spider=demo,status={status},bucket={bucket} total=1i,success={int(ok)}i,failure={int(not ok)}i,active={active}i,seconds={elapsed} {time.time_ns()}"
        try:
            write([line])
        except Exception as exc:
            print(f"监控上报失败: {exc}")


def main():
    run_task(lambda: time.sleep(0.05))
    print(
        query(
            "SELECT status,bucket,sum(total) AS tasks FROM spider_tasks GROUP BY status,bucket"
        )
    )


if __name__ == "__main__":
    main()
