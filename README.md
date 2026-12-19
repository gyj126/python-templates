# Python Templates

36 个可独立复制的 Python 3.14 脚本。每个文件都有运行入口，安装对应依赖后即可使用。Kafka 和 RabbitMQ 目录各含一个任务推送脚本，测试与模板互相独立。

## 快速开始

安装 uv、Python 3.14 和系统 Chrome。Tkinter 需要带 Tk 支持的 Python 和桌面环境，消息队列与监控实测需要 Docker Compose。

```sh
git clone https://github.com/gyj126/python-templates.git
cd python-templates
uv sync --locked
cp -n .env.example .env
uv run python "03 tkinter模板/06 爬虫控制面板.py"
uv run python "01 playwright模板/01 启动系统默认浏览器.py"
```

[.env.example](.env.example) 只放连接地址和令牌。如果已有 .env，按需补上缺少的连接项。单独复制文件时，按文件顶部的第三方导入安装依赖，版本见 [pyproject.toml](pyproject.toml)。需要连接的脚本在文件顶部调用 load_dotenv()。其余参数直接改脚本。

## 选模板

| 目录 | 编号与用途 | 主要依赖 |
| --- | --- | --- |
| [01 Playwright](01%20playwright模板) | 01 启动，02 持久化，03 扩展接管，04 调试发现，05 指定 CDP 地址 | playwright、python-dotenv |
| [02 DrissionPage](02%20drissionpage模板) | 01 启动，02 持久化，03 接管，04 无头，05 多标签页 | DrissionPage、python-dotenv |
| [03 Tkinter](03%20tkinter模板) | 01 窗口，02 表单，03 线程，04 日志，05 进度，06 爬虫面板 | 标准库 |
| [04 Kafka](04%20基于Kafka的爬虫模板) | 任务推送 1 个，同步多线程 2 个，异步多协程 4 个。每个目录中 01 无失败队列，02 有失败队列 | 按版本安装 confluent-kafka 或 aiokafka，另需 loguru、python-dotenv |
| [05 RabbitMQ](05%20基于RabbitMQ的爬虫模板) | 任务推送 1 个，串行、线程、协程各 2 个。01 无死信，02 有死信 | pika 或 aio-pika、loguru、python-dotenv |
| [06 监控](06%20监控打点上报模板) | InfluxDB 和 Prometheus 各 3 个。01 基础，02 批量写入或并发采集，03 爬虫指标 | InfluxDB 用 python-dotenv，Prometheus 用 prometheus-client |

### 浏览器和桌面界面

- 默认使用已安装的 Chrome。直接修改脚本中的 URL、HEADLESS。Playwright 可将 channel 改为 msedge，DrissionPage 可调用 opts.set_browser_path()。启动示例打印页面标题与首个 h1，目标网页须有该元素。
- 02 示例默认分别使用家目录下的 .templates-playwright 和 .templates-drission。可将 PROFILE 指向空的专用目录，避免同时打开同一个配置目录。
- Playwright 03 需要安装并授权 Playwright MCP 扩展，在本机设置 PLAYWRIGHT_MCP_EXTENSION_TOKEN。04 默认使用 remote-debugging://chrome，需在 Chrome 开启远程调试并允许连接。05 使用 CDP_URL。DrissionPage 03 使用不含协议的 CDP_ADDRESS。仅在可信本机开放调试端口，接管示例会打印标签标题和网址。
- Tkinter 06 演示一次最多读取 10 块、每块 4096 字节。后台任务通过队列更新界面，停止按钮在下次读取前生效。

### 消息队列

```sh
docker compose up -d kafka rabbit
# 以下命令分别在两个终端运行，先启动消费者，再发消息
uv run python "04 基于Kafka的爬虫模板/同步/02 有失败队列-多线程.py"
uv run python "04 基于Kafka的爬虫模板/00 任务推送.py"

uv run python "05 基于RabbitMQ的爬虫模板/协程/01 无死信队列.py"
uv run python "05 基于RabbitMQ的爬虫模板/00 任务推送.py"
```

把爬虫逻辑写在 process(data)，输入是 JSON 对象，抛出异常表示失败。默认持续运行，Ctrl+C 退出。Kafka 的 `BaseSpider` 不指定主题和消费组。在文件末尾的 `Spider(BaseSpider)` 中设置 `task_topic`、`group_id` 和有失败队列时的 `failed_topic`。RabbitMQ 的队列和交换机名称在 Spider 类顶部修改。创建 `spider = Spider()` 后，RabbitMQ 串行版调用 `spider.run()`，多线程版调用 `spider.run(thread_count=2)`，多协程版调用 `asyncio.run(spider.run(coroutine_count=2))`。并发数必填，示例中的 2 可自行修改。两个模板目录各有一个独立的 `00 任务推送.py`。修改其中的 URL 和目标名称，Kafka 的 `topic` 对应子类的 `task_topic`，RabbitMQ 的 `queue` 对应消费者声明的队列。推送脚本分别依赖 confluent-kafka 和 pika，都需要 python-dotenv。异步模板使用异步 I/O，避免在协程中执行阻塞调用。

- Kafka 默认消费 example_task。无失败队列时记录错误后提交；有失败队列时等待 example_failed 投递确认，失败时保留消息 key，在任务字典中新增或更新 `error_message`，例如 `{"id": 2, "error_message": "页面解析失败"}`。失败消息未投递成功时不提交原消息。处理完成到提交之间宕机会重复消费，业务需幂等。单次处理耗时要小于 max.poll.interval.ms。
- Kafka 同步版调用 `spider.run(thread_count=1)` 即可单线程消费。一个 Spider 管理线程池，每个线程独立创建 Consumer，同组分摊分区，逐条同步提交。消费循环抛出异常时，当前线程关闭旧 Consumer，等待 3 秒后重新连接。业务异常仍按所选模板处理。要让 4 个线程都工作，任务 Topic 至少需要 4 个分区。线程池会等待运行中的任务结束，手动中断可能需要多按一次 Ctrl+C。未提交的任务会在同组重启后重新消费。
- Kafka 异步版可选 [aiokafka](04%20基于Kafka的爬虫模板/异步/aiokafka) 或 [confluent-kafka](04%20基于Kafka的爬虫模板/异步/confluent-kafka)。前者使用原生 asyncio 客户端，后者使用 `confluent_kafka.aio`，库内部会使用线程池。两版都只需指定协程数。调用 `asyncio.run(spider.run(coroutine_count=1))` 即可单协程消费。每个协程独立创建 Consumer，同组分摊分区，逐条处理并提交当前分区的位点。消费或提交异常时，只有出错的协程等待 3 秒后重连。消费者重新加入组时可能触发分区再分配。要让 4 个协程同时消费，任务 Topic 至少需要 4 个分区。
- RabbitMQ 协程版每个协程订阅一次队列，每次预取一条消息。无死信时默认队列 example_plain，失败后拒绝并丢弃。有死信时默认 example_dlx，失败消息进入 example_dlx.dead。使用死信示例时，把生产脚本里的 queue 改为 example_dlx。切换死信配置时请用不同队列名，避免声明参数冲突。未确认的消息在连接断开后可再次投递。

### 监控

Compose 使用 InfluxDB 3 Core 3.12.4 和 Prometheus 3.17.0。InfluxDB 使用内存存储，重启后需要重新生成令牌。以下命令在新容器上执行一次，令牌只保留在当前 shell 中。

```sh
docker compose up -d influx prometheus
# 等服务启动后执行
INFLUX_TOKEN=$(docker compose exec -T influx influxdb3 create token --admin --format json | uv run python -c 'import json,sys; print(json.load(sys.stdin)["token"])')
export INFLUX_TOKEN
uv run python "06 监控打点上报模板/InfluxDB/03 爬虫业务监控.py"
# 容器抓取前，将下面脚本里的 HOST 改为 0.0.0.0
uv run python "06 监控打点上报模板/Prometheus/03 爬虫业务监控.py"
```

InfluxDB 示例使用 HTTP 写入并以 SQL 回查。耗时以秒为单位，按 1 秒分为 fast、slow 两组。可用以下 SQL 汇总结果。

```sql
SELECT status, bucket, sum(total) AS tasks, avg(seconds) AS mean_seconds
FROM spider_tasks GROUP BY status, bucket
```

Prometheus 每秒抓取一次 [指标端点](http://127.0.0.1:18080/metrics)。脚本默认只监听回环地址，容器访问时改用 0.0.0.0，这会向可达网络公开示例指标，请在可信环境使用。打开 [Prometheus](http://127.0.0.1:19090) 分别查询成功任务数和耗时分布。

```promql
sum(spider_tasks_total{status="success"})
histogram_quantile(0.95, sum by (le) (spider_duration_seconds_bucket))
```

## 自动化测试

先停止手动启动的示例和 Compose 服务，确保 19092、15673、18181、19090、18080 端口空闲。完整测试脚本适用于 macOS/Linux，需要 sh、curl、uv、Chrome、可用桌面及 Docker。首次运行会下载镜像。

```sh
docker compose down
uv run pytest -q tests/test_basic.py
./tests/run.sh
# 跳过浏览器、Tk 测试
./tests/run.sh -m 'not desktop'
uv run ruff check .
uv run ruff format --check .
```

脚本使用独立 Compose 项目、随机队列和 Topic，结束后清理本次测试容器和卷。测试使用临时浏览器目录和本地 HTTP 页面。CDP 用显式本地端口验证，扩展只检查缺少令牌时的错误提示。扩展授权和 Chrome 调试发现需要按上文手动验证。

若抓取失败，在 Prometheus 的 Targets 页面检查 host.docker.internal 是否可达。若 Kafka 首次启动尚未就绪，请检查 docker compose logs kafka。手动运行的服务可用 docker compose down -v 清理，该操作会删除该项目的临时卷。
