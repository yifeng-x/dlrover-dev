# 弹性聚合服务部署

内部链路：`Master → ClusterIP Service → 聚合 Pod → MySQL`。使用已有 namespace；默认单副本，无接口令牌、建表 Job 和数据卷。

## 准备

1. 新库执行 [schema.sql](../../dlrover/dashboard/elastic/schema.sql)。已有 `jobs` 的库执行 [migrate_baselines.sql](../../dlrover/dashboard/elastic/migrate_baselines.sql)，可重复执行。仍使用旧表名 `elastic_jobs` 的库先执行一次 [migrate_jobs.sql](../../dlrover/dashboard/elastic/migrate_jobs.sql)。已有库还需执行 [migrate_platform_timing.sql](../../dlrover/dashboard/elastic/migrate_platform_timing.sql)。已有库在上述迁移后，暂停 Dashboard 写入并执行 [migrate_integer_seconds.sql](../../dlrover/dashboard/elastic/migrate_integer_seconds.sql)，将三张表的时间列统一为整数秒。运行账号需要 `jobs`、`elastic_events`、`cluster_baselines` 的 SELECT、INSERT、UPDATE 权限。真实 API 模式保存完整基线，并分别写入名称、类型、资源池、周期起止、指标快照与创建时间字段。升级脚本从历史 payload 回填可恢复的字段，历史记录的真实创建时间未知时保留 NULL，部署后可通过 `SHOW CREATE TABLE cluster_baselines` 核对表结构。
2. 在 [configmap.yaml](configmap.yaml) 填写数据库连接参数和 Prometheus 地址，实际密码按现有内部配置流程注入，不提交到仓库。
3. 构建并推送镜像，将 [deployment.yaml](deployment.yaml) 的 `image` 改为实际地址：

```bash
docker build -f deploy/elastic-dashboard/Dockerfile \
  -t YOUR_REGISTRY/dlrover/elastic-dashboard:0.1.0 .
docker push YOUR_REGISTRY/dlrover/elastic-dashboard:0.1.0
```

## 低开平台和集群筛选

设置 `DLROVER_LOW_CODE_BASE_URL: "https://platform.example.com"`，可带端口。完成任务和排队详情共用该地址，服务自动拼接接口路径。设置 `DLROVER_LOW_CODE_MOCK: "true"` 时两者同时使用模拟服务。

页面暂时隐藏资源池选项，统一传入 `resource_pool=default`，任务统计覆盖集群内所有资源池。

编辑 `elastic-dashboard-config` 的 `data.filter-options.yaml`，集群名和资源池名使用平台接口中的实际值。例如：

```yaml
data:
  filter-options.yaml: |
    prod-east:
      - A100 训练池
      - 共享资源池
    prod-west:
      - 潮汐资源池
```

应用更新后的 ConfigMap。首次升级需要同时应用新的 Deployment 以挂载配置目录；后续只需更新 ConfigMap。Kubernetes 将内容投射到 Pod 后，后端每次收到 `GET /api/v1/elastic/filter-options` 都读取当前文件，打开的真实 API 页面每 15 秒刷新选项。集群可以配置为空列表，仍可查询全部资源池。空映射 `{}` 或缺少此文件时，看板显示“未配置集群”。集群外启动后端时，可通过 `DLROVER_FILTER_OPTIONS_FILE` 指向相同格式的本地文件。

若使用单独维护的 `elastic-dashboard-config.yaml`，部署和更新都应使用该文件。同名 ConfigMap 再次应用仓库默认的 `configmap.yaml` 会将筛选项改回 `{}`。以下以已有的 `dlrover` 命名空间为例：

```bash
kubectl -n dlrover apply -f deploy/elastic-dashboard/elastic-dashboard-config.yaml
kubectl -n dlrover get configmap elastic-dashboard-config -o go-template='{{index .data "filter-options.yaml"}}{{"\n"}}'
kubectl -n dlrover exec deploy/elastic-dashboard -c api -- sh -c 'p="${DLROVER_FILTER_OPTIONS_FILE:-/etc/dlrover/dashboard/filter-options.yaml}"; echo "$p"; cat "$p"'
kubectl -n dlrover logs deploy/elastic-dashboard -c api --since=10m | grep filter-options
```

`DLROVER_FILTER_OPTIONS_FILE` 指定后端容器内可读的 **文件路径**。默认挂载使用整个目录，ConfigMap 卷同步后，下次请求即可看到新映射。若覆盖路径，请确保文件挂载到对应位置；单文件 `subPath` 挂载不会接收后续更新。通过 ConfigMap 的 `envFrom` 修改路径变量后，执行 `kubectl -n dlrover rollout restart deployment/elastic-dashboard` 让新 Pod 获取环境变量。

每个 API 进程首次读取、配置路径或有效选项变化、读取异常恢复时，会以 INFO 记录 `loaded`（集群及资源池数量）或 `mapping is empty`（空映射）。文件缺失时首次记录 WARNING（`file missing`）。配置不变时，重复读取和完整选项列表仅记录 DEBUG，因此最近 10 分钟内可能没有相关 INFO 日志。空文件、格式错误或读取失败会返回 HTTP 503，日志中包含路径和原因。

筛选选项和任务同步进度的成功轮询、运行中任务的快照上报（含首次）、事件和快照写入的成功访问日志均为 DEBUG。新增事件和任务终态仍通过 `Dashboard ingest` 记录 INFO。HTTP 错误仍记录 WARNING。

## 部署与接入

启动入口直接写在 `deployment.yaml` 的 `/bin/bash -c` 多行 `command` 中：

```bash
python -m dlrover.dashboard.elastic --host 0.0.0.0 --port 8080
```

日志通过 `tee` 同时输出到容器标准输出和 `/data/logs/elastic-dashboard/elastic-dashboard.log`（容器本地文件）。命令使用 `exec` 保留 Python 退出码并直接接收 SIGTERM。

以下使用已有 `dlrover` namespace：

```bash
kubectl -n dlrover apply \
  -f deploy/elastic-dashboard/serviceaccount.yaml \
  -f deploy/elastic-dashboard/configmap.yaml \
  -f deploy/elastic-dashboard/deployment.yaml \
  -f deploy/elastic-dashboard/service.yaml
kubectl -n dlrover rollout status deployment/elastic-dashboard --timeout=300s
```

在各训练命名空间应用 [training-namespace-rbac.yaml](training-namespace-rbac.yaml)，授权 Dashboard ServiceAccount 只读列出该命名空间的 ElasticJob。若 Dashboard 位于其他命名空间，调整 RoleBinding 的 subjects.namespace。如显式配置集群名，Dashboard 和 Master 使用相同的 `DLROVER_CLUSTER`。升级已部署 CronJob 的环境时，停用旧的 `elastic-dashboard-reconcile` CronJob。

看板仅使用 ConfigMap 中配置的筛选选项。需要核对本地 Kubernetes 作业状态时，在 Dashboard 上显式设置 `DLROVER_CLUSTER` 为对应的平台集群名。未设置时，仅同步平台任务。

Master 可通过环境变量指定集群名。若使用 Master 的自动发现功能，请为 Master 绑定集群身份只读权限，例如：

```bash
kubectl apply -f deploy/elastic-dashboard/cluster-identity-rbac.yaml
kubectl -n kube-system create rolebinding benefit-master-cluster-name --role=dlrover-cluster-name --serviceaccount=elastic-training:benefit-master --dry-run=client -o yaml | kubectl apply -f -
kubectl create clusterrolebinding benefit-master-cluster-uid --clusterrole=dlrover-cluster-uid --serviceaccount=elastic-training:benefit-master --dry-run=client -o yaml | kubectl apply -f -
```

真实 API 模式进入弹性任务分析或切换范围时先读组件库，再按需后台同步。5 分钟内的成功结果直接复用，手动刷新可立即同步，同一范围内的并发请求共用进度。首次查询最近 24 小时，后续查询从最近成功时间回退 5 分钟；查看历史完成任务时补查对应日期。同步状态保存在进程内，Pod 重启后重新取数；任务、事件和基线仍保存于 MySQL。无用户请求时不定时轮询。

提交 ElasticJob 时，将下面的变量加入 `spec.replicaSpecs.dlrover-master.template.spec.containers` 中实际运行 Master 的容器的 `env`：

```yaml
env:
  - name: DLROVER_ELASTIC_EVENT_URL
    value: "http://elastic-dashboard.dlrover.svc.cluster.local:8080/api/v1/elastic/events"
```

Master 从该标准事件 URL 推导同服务的生命周期上报地址。若生命周期使用独立地址，在同一容器中显式设置 `DLROVER_MASTER_LIFECYCLE_URL`；可用 `DLROVER_MASTER_LIFECYCLE_ENABLED=false` 关闭该任务的生命周期上报。地址变更时更新任务提交模板，新建 Master Pod 从环境变量读取新地址。

Master 在独立后台线程每 10 秒只读查询本任务 Worker Pod 并更新内存指标，Prometheus 拉取 `/metrics`。此流程不依赖上述事件 URL。GPU 曲线需要在 ConfigMap 设置 `DLROVER_PROMETHEUS_URL` 并配置 Prometheus 抓取 Master，建议间隔 10 秒；长期回溯需保证历史保留时间。

Master 向 `/api/v1/elastic/job-snapshots` 上报组件生命周期；前端 `/api` 同源代理到上述 Service 的 8080 端口，页面使用 `?mode=api`。更换 namespace 时同步修改 Service 地址。内部调用无需 Authorization 请求头。

## 故障隔离

Master 先记录事件日志，再非阻塞入队；单个后台守护线程负责 HTTP，每次 I/O timeout 为 1 秒，最多尝试两次。队列最多 32 条、单条最多 1 MiB；网络失败、队列满或超限只影响 HTTP 投递，日志仍保留。即使 DNS/网络调用挂起，也不会让控制线程等待网络、无限增加线程或阻止 Master 退出。退出时不等待队列清空，缺失事件需从日志补导。

Brain、Master 的启动、健康检查和扩缩容决策不依赖聚合服务就绪。MySQL 使用 SQLAlchemy 连接池（每 Pod 20 个常驻、最多 10 个溢出连接，等待上限 3 秒）。聚合服务的 `/readyz` 检查 MySQL 和表，失败仅摘除聚合 Pod；`/healthz` 不依赖数据库。不要将此服务加入其他组件的启动等待或健康探针。未配置事件 URL 时不创建 HTTP 发送线程。

接口与数据缺口见 [接口文档](../../docs/design/elastic-dashboard-api-cn.md)，本地调试、补导和测试见 [开发说明](../../dlrover/dashboard/elastic/README.md)。

## 随 DLRover Helm release 安装前端

先按上文创建聚合服务。在仓库根目录构建前端镜像并推送到集群可拉取的仓库：

```bash
IMAGE=YOUR_REGISTRY/dlrover/elastic-dashboard-web:0.1.0
docker build -f deploy/elastic-dashboard/Dockerfile.frontend -t "$IMAGE" .
docker push "$IMAGE"
```

在现有 DLRover 安装用的 values 文件中加入以下字段，并替换镜像地址：

```yaml
dashboardWeb:
  enabled: true
  image: YOUR_REGISTRY/dlrover/elastic-dashboard-web:0.1.0
  backend: elastic-dashboard:8080
```

沿用原 release 名称、命名空间和 values 文件，例如：

```bash
helm upgrade --install dlrover ./helm_install -n dlrover \
  -f helm_install/custom-values.yaml --wait
kubectl -n dlrover port-forward svc/elastic-dashboard-web 18080:80
```

浏览器打开 `http://127.0.0.1:18080/?mode=api`。前端 Service 类型为 ClusterIP，平台网关可以将已鉴权的页面入口转发到其 80 端口。Nginx 启动时需要能够解析后端 Service；若聚合服务在另一命名空间，将 `backend` 改为 `elastic-dashboard.<后端命名空间>:8080`。

## 使用已有源码卷在集群中调试前端

在 [frontend.yaml](frontend.yaml) 中将 `claimName` 改为部署命名空间中已有的源码 PVC 名称。
`subPath` 指向卷内包含前端 `package.json` 和 `package-lock.json` 的目录。默认值
`web/elastic-dashboard` 假设卷根就是仓库根目录。如果卷根就是前端目录，删除 `subPath` 行。

```bash
kubectl -n dlrover apply -f deploy/elastic-dashboard/frontend.yaml
kubectl -n dlrover rollout status deployment/elastic-dashboard-web-dev --timeout=300s
kubectl -n dlrover port-forward svc/elastic-dashboard-web-dev 18080:80
```

Pod 启动后在挂载的源码目录执行 `npm ci` 并启动 Vite，依赖保存在 Pod 的临时卷中。
Pod 需要能拉取 Node 镜像并访问项目使用的 npm registry。浏览器打开
`http://127.0.0.1:18080/?mode=api`。直接编辑共享卷上的前端源码，Vite 会检测改动并热更新。
更新依赖清单后，执行 `kubectl -n dlrover rollout restart deployment/elastic-dashboard-web-dev` 重新安装依赖。

### 用真实 ElasticJob 联调外部数据 mock

前端选择「真实 API」。在测试用 Dashboard 的 ConfigMap 设置以下变量并重启
Dashboard Pod。示例时间使用北京时间，请换为本次真实作业提交之前的历史时间。
此流程会通过正常接口写入平台时间、模拟排队数据和基线，建议使用测试数据库。

```yaml
filter-options.yaml: |
  default: ["A100 训练池"]
DLROVER_CLUSTER: "default"
DLROVER_LOW_CODE_MOCK: "true"
DLROVER_LOW_CODE_MOCK_BASELINE_START: "2026-11-25 09:00:00"
```

- 开启 mock 后默认访问 Dashboard 自身 8080 端口的低开测试接口。使用其他端口时，通过 `DLROVER_LOW_CODE_MOCK_URL` 设置模拟服务地址，例如 `http://127.0.0.1:8081`。
- 修改集群名使其与 Master 上报值一致。设置基线开始时间后，本地低开模拟接口才可访问。
  示例生成两条普通调度任务，分别于 10:00 和 10:30 完成，排队 0 秒和 300 秒。
  选择当天 09:00–11:00 并确认该范围内没有弹性调整，预览并保存非弹性基线。
  预期平均 JCT 为 70 分钟，有效完成样本为 2。
- 真实任务沿用 Master 的事件和生命周期上报，提交时配置
  `DLROVER_ELASTIC_EVENT_URL`。模拟低开接口只为组件已记录成功完成且具有起止时间的
  ElasticJob 返回完成记录，使用平台任务 ID 或作业 UID、实际起止时间和资源池。
  资源池缺失时使用 default，排队数据缺失时模拟 30 秒（最多为作业耗时）。
  等待 GPU 总数仍显示缺失。
- 集群 GPU 使用率通过 `DLROVER_PROMETHEUS_URL` 查询 npu-exporter 上报的 `npu_chip_info_hbm_utilization`。
  任务页的实际 GPU 数仍依赖 `DLROVER_PROMETHEUS_URL` 和 Master 指标抓取。
  在 Master 使用 `DLROVER_SWANLAB_MOCK=true`、`DLROVER_SWANLAB_MOCK_FILE`
  和指向候选性能 fixture 的 `DLROVER_BENEFIT_HTTP_URL` 执行真实调整。
  [Master 配置、训练采样生成与手动触发步骤](../../docs/design/vertical-elastic-benefit-k8s-mock-test-cn.md)
- 完成一次被采纳的调整并正常结束训练后，查询覆盖该事件和任务完成时间的当前周期。
  核对有效次数、任务明细中的调整记录和「弹性分析」中的同一事件，再刷新查看保存的基线。
  接真实平台时关闭 `DLROVER_LOW_CODE_MOCK`，移除 mock 基线开始时间，并配置实际平台的 `DLROVER_LOW_CODE_BASE_URL`。
