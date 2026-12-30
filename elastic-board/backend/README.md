# Elastic Board 后端

本目录可独立交付，无需前端或 DLRover 源码。

[Postman 测试指南及导入文件](docs/postman/README.md) 支持单条调试和 Runner 批量运行。

[后端接口测试指南](docs/api-test.md) 提供测试环境配置、全部 17 个 HTTP 操作的请求示例和自动断言。

## 后端分包

后端使用 FastAPI 和 Uvicorn。`main.py` 处理启动参数，`api/server.py` 中的 `create_app()` 负责应用生命周期、错误响应和中间件。`api/routers/__init__.py` 统一组装 APIRouter，`api/dependencies.py` 为路由提供当前应用的看板服务和任务同步器。

| 子包 | 职责 |
| --- | --- |
| api/routers | health 探针、jobs 任务与 JCT、cluster 总览与基线、ingest 上报、sync 同步、mock 模拟接口 |
| schemas | 按业务组织 Pydantic v2 请求、查询和响应模型 |
| common/config.py | 环境变量映射、配置校验、监听默认值与请求体限制 |
| elastic_board/bootstrap.py | 创建看板服务、MySQL 存储实例和任务同步器，按顺序释放资源 |
| service | 上报写入、模拟平台数据、单任务看板、集群总览、历史基线、任务同步与匹配 |
| domain | 事件分组、收益评估、JCT 和作业分类规则 |
| integrations | 低开平台、Prometheus、GPU 指标接口和 Kubernetes |
| models | SQLAlchemy 声明基类及任务、事件、集群基线的 ORM 映射 |
| storage | MySQL 连接、读写、记录校验与序列化及 sql/ 脚本 |
| common | 共享异常、日志、筛选配置、数值及文本校验、时间转换和错误诊断 |

路由通过 service 访问数据，API 层不直接调用存储实例。基线保存由 service 重新计算快照并校验预览 ID，路由负责将冲突映射为 HTTP 409。新增平台接入放在 integrations，业务流程由 service 编排。domain 不访问数据库或网络。存储仅支持 MySQL 8，启动时通过 MySQLEventStore.from_env() 读取连接配置，缺少必需参数会直接报错。

### 配置加载顺序

`elastic_board/common/config.py` 使用 pydantic-settings。优先级从高到低为构造参数、进程环境变量、当前工作目录下的 UTF-8 `.env`、字段默认值。只读取声明的配置项，`.env` 仅作模板。`API_BIND` 用于 Compose 的端口映射，Python 监听地址由 `--host` 和 `--port` 指定。

`get_settings()` 在进程内复用平台配置。`MySQLSettings` 在初始化连接池时读取 `DLROVER_MYSQL_*`，默认端口为 3306。密码和 Prometheus 令牌使用 SecretStr。修改环境变量或 `.env` 后重启进程。筛选项 YAML 文件内容仍按请求读取，支持 ConfigMap 更新。

测试时可调用 `Settings.from_env(mapping)` 或 `MySQLSettings.from_env(mapping)`，只使用传入的环境变量字典和模型默认值，缺失凭证不会从其他来源补齐。

上报模型保留 Master 扩展字段，写入时使用 `model_dump(exclude_unset=True)` 区分未上报和显式 null。业务规则仍由 service 和 storage 校验。可在本地通过 `python -c "from elastic_board.api.server import app; print(app.openapi()['paths'].keys())"` 查看路由。

业务服务包使用单数名称，导入示例为 `elastic_board.service.dashboard.DashboardService`。HTTP 路径和数据库表结构保持不变。

## FastAPI 启动与运行

安装依赖并设置 MySQL 环境变量后，在 backend 目录任选一种方式启动。Docker 镜像继续使用第一种方式。

```bash
python main.py --host 0.0.0.0 --port 8080
uvicorn main:app --host 0.0.0.0 --port 8080 --lifespan on --no-access-log
```

应用在启动时初始化 MySQL 连接池、可选的 Prometheus 客户端和任务同步器，退出时先等待同步器结束再关闭连接池。保留 ASGI lifespan。每个实例默认运行一个 worker，任务同步状态保存在进程内。同步数据库和外部 HTTP 查询在线程池中执行。

`GET /healthz` 检查进程，`GET /readyz` 检查数据库表是否可读。原有 `/api/v1/elastic/` 接口保持不变。POST 接受带 Content-Length 的 JSON 请求，最大 1 MiB，读取超时 5 秒。默认关闭公开的 OpenAPI 和文档路由，用户和上报端鉴权由网关负责。

## Kubernetes 独立部署

在当前目录执行。以下示例使用已有命名空间。将上下文、命名空间、仓库和版本替换为实际值，并将 deploy/deployment.yaml 的 image 设置为同一镜像地址。私有仓库需在目标平台配置拉取凭证。

```bash
CTX=target-api
NS=elastic-board
IMAGE=registry.example.com/elastic-board-api:0.1.0
docker build -t "$IMAGE" .
docker push "$IMAGE"
```

1. 准备独立 MySQL 8 数据库。新库执行下方初始化命令，已有库先核对迁移版本。更新 deploy/configmap.yaml 中的数据库、低开平台、Prometheus 和筛选集群。确保后端 Pod 可访问这些地址。保持 DLROVER_CLUSTER 为空，避免对宿主集群执行训练作业对账。
2. 通过平台密钥管理创建同命名空间的 Secret `elastic-board-api-credentials`，键名见 examples/secret.env.example。也可以在本地用以下命令首次创建，填写真实值后再运行最后一行。不要提交 secret.env。

```bash
mysql -h DB_HOST -u DB_ADMIN -p dlrover_dashboard < elastic_board/storage/sql/schema.sql
umask 077
cp examples/secret.env.example secret.env
# 编辑 secret.env 后再执行
kubectl --context "$CTX" -n "$NS" create secret generic elastic-board-api-credentials --from-env-file=secret.env
```

提交前检查目标环境。Kubernetes 使用 deploy/ 下的配置，不加载 Compose 的 .env。

```bash
kubectl --context "$CTX" -n "$NS" apply --dry-run=server -f deploy/
kubectl --context "$CTX" -n "$NS" apply -f deploy/
kubectl --context "$CTX" -n "$NS" rollout status deployment/elastic-board-api
kubectl --context "$CTX" -n "$NS" port-forward service/elastic-board-api 18080:8080
```

保持端口转发，在另一终端执行 `curl -f http://127.0.0.1:18080/readyz`。修改配置并重新 apply 后执行 `kubectl --context "$CTX" -n "$NS" rollout restart deployment/elastic-board-api`。

默认仅集群内部可访问。使用平台网关时将流量转至 elastic-board-api 的 8080 端口。若使用 Ingress，请替换 examples/ingress.yaml 的 ingressClassName、域名和 TLS Secret，提前准备证书。后端网关应限制来源并区分 Master 上报和用户访问，保持 /api/v1/elastic 路径不变。模板本身不提供鉴权。确认访问策略生效后执行 `kubectl --context "$CTX" -n "$NS" apply -f examples/ingress.yaml`。

## Docker Compose

在本目录操作。准备可访问的 MySQL 8 数据库。新库使用有建表权限的账号执行以下命令，已有库先核对表结构及 elastic_board/storage/sql/migrate_*.sql，按实际版本升级。运行账号需要 SELECT、INSERT 和 UPDATE 权限。

```bash
mysql -h DB_HOST -u DB_ADMIN -p dlrover_dashboard < elastic_board/storage/sql/schema.sql
cp .env .env
```

填写 .env 中的数据库凭证、原训练平台 API 和监控地址。修改 filter-options.yaml，集群名需要与 Master 上报值一致。容器内的 localhost 指向容器自身。生产环境通过平台密钥服务注入凭证。

```bash
docker compose up -d --build
docker compose ps
curl -f http://127.0.0.1:8080/readyz
curl -f http://127.0.0.1:8080/api/v1/elastic/filter-options
```

API_BIND 默认为 127.0.0.1:8080。跨主机部署时通过宿主机网关将此地址发布为内网 HTTPS 服务，例如 https://board-api.example.com。也可以将 API_BIND 改为可达的内网 IP 和端口，并限制来源。请勿直接暴露到公网。

/healthz 检查进程，/readyz 检查存储。修改配置后执行 `docker compose up -d --force-recreate`。

## 单独构建镜像

```bash
docker build -t elastic-board-api:local .
docker run --rm --env-file .env -p 127.0.0.1:8080:8080 \
  -v "$PWD/filter-options.yaml:/etc/dlrover/dashboard/filter-options.yaml:ro" elastic-board-api:local
```

## Python 后端

使用 Python 3.10+ 和系统时区数据库。以下命令在 backend 目录执行。本地运行可先复制模板，编辑实际的数据库凭证和平台地址。已有环境变量时可跳过复制。请勿提交 `.env`。

```bash
cp -n .env .env
# 编辑 .env 后继续
python3 -m venv .venv
. .venv/bin/activate
python -m pip wheel --no-deps . -w dist
python -m pip install dist/elastic_board-*.whl
export DLROVER_FILTER_OPTIONS_FILE="$PWD/filter-options.yaml"
elastic-board --host 0.0.0.0 --port 8080
```

Wheel 包含根目录的 `main.py` 和包内的 `elastic_board/bootstrap.py`，可复制到目标机器后用 pip 安装。在任意目录使用 `elastic-board` 启动。

## 测试

在 backend 目录安装 pytest 后，运行 `python -m pytest -q` 执行不依赖数据库的测试。存储集成测试默认跳过。

完整测试请将 DLROVER_MYSQL_* 指向专用 MySQL 8 测试实例和已有连接库，执行 `DLROVER_TEST_MYSQL=1 python -m pytest -q`。每个存储用例都会创建独立的 `elastic_board_test_<随机标识>` 数据库，并在结束后删除该临时库。测试账号需具备这些临时库的建库、删库、表结构变更与读写权限。生产运行账号仍只需 SELECT、INSERT 和 UPDATE。

## 训练集群接入

- 在训练任务模板中配置 DLROVER_ELASTIC_EVENT_URL=https://board-api.example.com/api/v1/elastic/events。Master 会推导生命周期地址，也可显式设置 DLROVER_MASTER_LIFECYCLE_URL=https://board-api.example.com/api/v1/elastic/job-snapshots。使用可从训练集群访问的后端网关域名，保留这两个固定路径。存量任务需保留旧地址转发。
- 后端未内置用户鉴权。通过受控网关分别授权用户和 Master，避免直接公开后端。前端 Nginx 仅允许任务同步、基线预览和保存的 POST 请求，Master 直接向后端网关上报。
- 独立部署时后端保持 DLROVER_CLUSTER 为空，跳过本地 Kubernetes 对账。Master 仍须上报正确集群名。强制删除等场景可能缺失终态，需要额外核对。
- 真实总览需要低开平台任务和排队接口。当前监控查询沿用原 NPU HBM 指标，集群总览查询未按资源池隔离。未配置 Prometheus 和 DLROVER_GPU_UTILIZATION_URL 时原逻辑会返回模拟 GPU 数据，生产环境务必配置真实监控并核对数据来源。
