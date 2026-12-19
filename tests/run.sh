#!/bin/sh
# 从仓库任意位置启动，退出时只清理本次创建的 Compose 项目。
# 命令失败或变量未定义时退出，避免在环境不完整时继续测试。
set -eu
cd "$(dirname "$0")/.."
# 按 uv.lock 安装依赖，锁文件和项目声明不一致时直接报错。
uv sync --locked
# 用当前进程号区分 Compose 项目。宿主机端口固定，同一台机器上请串行运行。
export COMPOSE_PROJECT_NAME="templates-test-$$"
compose() { docker compose --env-file /dev/null -f compose.yaml -p "$COMPOSE_PROJECT_NAME" "$@"; }
# 退出时清理这次测试的容器、网络和卷。
trap 'compose down -v' EXIT
trap 'exit 130' INT TERM
compose up -d
# 等待四个服务就绪。此时还没有令牌，InfluxDB 返回 401 表示已能响应鉴权请求。
for attempt in $(seq 1 60); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18181/health)" = 401 ] &&
       curl -fsS http://127.0.0.1:19090/-/ready >/dev/null 2>&1 &&
       compose exec -T rabbit rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1 &&
       compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:19092 --list >/dev/null 2>&1; then
        break
    fi
    if [ "$attempt" = 60 ]; then compose ps; exit 1; fi
    sleep 1
done
# 从临时数据库创建令牌，只传给本次测试进程，不写入 .env。
INFLUX_TOKEN=$(compose exec -T influx influxdb3 create token --admin --format json | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["token"])')
export INFLUX_TOKEN
# 原样传递命令行参数，例如 ./tests/run.sh tests/test_queues.py -k kafka。
.venv/bin/pytest -q "$@"
