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


def main():
    now = time.time_ns()
    lines = [f"batch_tasks,spider=demo records={n}i {now + n}" for n in range(1, 11)]
    for start in range(0, len(lines), 5):
        write(lines[start : start + 5])
    print(query("SELECT * FROM batch_tasks ORDER BY time DESC LIMIT 10"))


if __name__ == "__main__":
    main()
