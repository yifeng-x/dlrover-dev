# 弹性收益聚合服务

独立 MySQL 服务，为 React 看板提供事件、收益和 JCT 查询。部署步骤见 [部署说明](../../../deploy/elastic-dashboard/README.md)，字段定义及数据缺口见 [接口文档](../../../docs/design/elastic-dashboard-api-cn.md)。

## 启动

```bash
python -m dlrover.dashboard.elastic --host 0.0.0.0 --port 8080
```

只保留 `--host`（默认 0.0.0.0）和 `--port`（默认 8080）。服务固定使用 MySQL，数据库表提前执行 `schema.sql` 创建，启动过程不执行 DDL。MySQL 连接使用 `DLROVER_MYSQL_HOST/PORT/DATABASE/USER/PASSWORD` 环境变量；可选 `DLROVER_MYSQL_SSL_CA` 启用证书及主机名验证。

原 `serve`、`init-db`、`import-events`、`import-job`、`export-events`、`--storage`、`--db` 已移除。SQLite 仅保留内部测试及旧 Master 本地日志兼容，不再是服务启动选项。

## 数据接入

内部接口不使用服务令牌。Master 配置 `DLROVER_ELASTIC_EVENT_URL` 后，通过有界队列异步发送事件；网络失败不阻塞弹性控制，原始日志保留供补录。

```text
GET  /healthz
GET  /readyz
GET  /api/v1/elastic/jobs
GET  /api/v1/elastic/jobs/{url-encoded-job-uid}/dashboard
GET  /api/v1/elastic/jct-statistics
POST /api/v1/elastic/events
POST /api/v1/elastic/job-snapshots
```

补录日志时，由采集器提取 `VerticalElasticEvent ` 后的原始 JSON，逐条 POST events。必须保留 event_id：重复记录返回 HTTP 200 且 inserted=false，内容冲突返回 422，临时存储故障返回 503，可重试。单事件最大 1 MiB。服务不提供独立日志导入或 SQLite 导出命令。

job-snapshots 接收组件生命周期。例如：

```json
{
  "job_uid": "actual-job-uid",
  "job_name": "train-001",
  "cluster": "cluster-a",
  "namespace": "elastic-training",
  "status": "completed",
  "submitted_at": 1793941440,
  "completed_at": 1793947200,
  "lifecycle_observed_at": 1793947201
}
```

状态支持 running/completed/failed/unknown；运行中 completed_at=null。过期快照不覆盖新状态，同时间冲突被拒绝。实际 JCT 为完成减提交时间，运行中耗时为本次查询减提交时间；失败或无效时间不计入成功 JCT。汇总支持 cluster、namespace 精确过滤，以及均值、最小/最大值、P50/P95。JCT 改善仍需冻结基线账本。

## 连接管理与可选数据源

MySQL 使用 SQLAlchemy Engine 和独立 Session：pool_size=20、max_overflow=10、pool_recycle=200、pool_pre_ping=True、pool_timeout=3 秒。Engine 创建时不访问数据库；请求结束归还连接，退出释放连接池。URL.create 处理凭据特殊字符，异常响应不包含连接信息。`models.py` 定义 ElasticJob、ElasticEvent，与预建表结构一致；插入使用 session.add()/flush()，查询使用 select()/session.get()，生命周期更新使用模型属性赋值。并发作业创建使用 MySQL insert().on_duplicate_key_update()，查询锁使用 with_for_update()；事件冲突回滚事务，重复插入使用 savepoint。服务启动仍不自动建表。

可选设置 `DLROVER_PROMETHEUS_URL` 和 `DLROVER_PROMETHEUS_TOKEN`。收益评估仅在没有持久化记录时查询 Prometheus；GPU 历史曲线始终查询 Prometheus，按作业标识匹配；不覆盖已记录的负收益或无效评估。此配置不再提供命令行参数。

## 测试与边界

```bash
python -m pip install -r deploy/elastic-dashboard/requirements.txt
python -m pytest dlrover/dashboard/tests/test_elastic_*.py -q
```

真实 MySQL 测试需配置独立测试库的连接变量，并设置 `DLROVER_TEST_MYSQL=1`；测试账号需建表和 DELETE 权限，未开启时 4 项测试跳过。

尚未自动同步平台生命周期，未实现 JCT 冻结基线、连续吞吐采集、真实停训区间、可靠投递队列和历史分页。单作业超过 10000 条原始事件返回 503，不静默截断；统计完整性标记仍为 false。缺失字段返回 null 或空数组，不生成模拟数据。

## 运行 Worker GPU 时序

Master 每 10 秒单独读取 Kubernetes Pod 列表，以任务 owner UID 校验归属，按 Pod UID 去重。仅统计 Running、未标记删除、训练容器处于 running 状态的 Worker，将当前 Pod spec 的加速器分配数量逐个求和，支持不同 Worker 配置。包括空闲但仍运行的 Worker；不等同于 GPU 利用率或参与训练的 rank 数。NVIDIA MIG 数值是分配的实例数，不折算整卡。

Master 每 10 秒只读采集运行 Worker 的 GPU 分配数，在内存中更新 Gauge，由 Prometheus 拉取；采集线程和指标抓取均不依赖聚合服务。聚合服务通过 `/api/v1/query_range` 查询历史曲线，不再周期写入 MySQL。

| Prometheus 原始指标 | 含义 |
| --- | --- |
| `dlrover_master_running_worker_allocated_gpus` | 运行 Worker 训练容器分配的加速器数量 |
| `dlrover_master_running_worker_count` | 运行 Worker 数 |
| `dlrover_master_worker_gpu_observation_valid` | 采样有效为 1，否则为 0 |
| `dlrover_master_worker_gpu_observed_timestamp_seconds` | 最近一次采集开始时间，Unix 秒 |

标签沿用 `cluster`、`namespace`、`job_uid`、`strategy`。必须配置聚合服务 `DLROVER_PROMETHEUS_URL`，并让 Prometheus 抓取 Master 的 `/metrics`（端口由 Master 的 `metrics_port` 配置决定），建议抓取间隔 10 秒。部署聚合服务不会自动创建 Prometheus 抓取配置。

`series.points[].gpus` 由 GPU 数、有效性及采样时间联合计算：采样失败、缺失或超过 30 秒返回 null；确认没有运行 Worker 才返回 0。多个抓取目标取最新有效观测，同一观测时间值冲突返回 null，不累加副本。查询覆盖任务提交至完成/当前时间，最多 2000 个等间距点，长任务会降低显示分辨率；缺少提交时间时使用已记录事件起点或最近一天，并在 missing_data 提示。历史覆盖范围取决于 Prometheus 保留时间，长期回溯需配置长期存储。该曲线用于展示，不作为精确计费依据。

MySQL 仅保存弹性事件、事件中的资源快照和任务生命周期/JCT。GPU 周期采样仅由 Prometheus 保存；events 接口拒绝 gpu_sample 上报并返回 422。Prometheus 查询失败仅令 GPU 曲线不可用并返回缺失说明，不阻塞其他弹性组件。

口径是实际运行容器的资源分配，包含空闲 GPU；MIG 按实例计数，不折算整卡。SwanLab 吞吐历史仍待接入。

## Master 任务采集和任务分析

提交 ElasticJob 时，在 Master 容器的环境变量中配置 `DLROVER_MASTER_LIFECYCLE_URL` 后默认异步登记 ElasticJob；只配置标准事件地址 `DLROVER_ELASTIC_EVENT_URL` 时自动推导同服务的 `/api/v1/elastic/job-snapshots`。显式设置 `DLROVER_MASTER_LIFECYCLE_ENABLED=false` 可关闭生命周期上报。未配置看板地址的任务不发送上报请求。每分钟重送运行快照，正常完成或失败时发送终态。进入弹性任务分析或刷新时，Dashboard 后台线程按命名空间核对仍在运行的任务。使用 POST /api/v1/elastic/task-sync 触发，GET 同路径读取同步状态。

弹性任务分析从组件库查询 `GET /api/v1/elastic/jobs?job_type=ElasticJob`，支持 `cluster`、`resource_pool` 筛选。详情按组件 UID 获取。平台任务与组件任务按集群和平台 ID 唯一关联；未同步的弹性任务在集群总览显示“任务信息待同步”。平台起止时间、累计排队秒数和资源池回填到 jobs；完整平台时间给出实测 JCT，只有 CR 创建到组件完成时间时展示组件观测耗时。存量 MySQL 需执行 `migrate_platform_timing.sql`。

### 集群总览与基线指标

在服务端配置 `DLROVER_LOW_CODE_BASE_URL=https://<平台域名>`。服务自动拼接 `/api/metrics-manage/v1/finished-task-list` 和 `/api/metrics-manage/v1/queue-info-metrics`，两者均由 `DLROVER_LOW_CODE_MOCK` 切换。服务通过 GET 传入必填的 `startDate`、`endDate`（北京时间 `YYYY-MM-DD`，首尾日期均包含）和可选的 `clusterName`。看板前端暂时传入 `resource_pool=default`，按集群查询全部资源池，基线以 `default` 保存和匹配。低开平台的 `scheduleType` 决定任务类型：弹性调度对应 `ElasticJob`，普通调度对应 `Common`。集群总览统计两类任务，弹性任务分析仅展示 ElasticJob（含关闭弹性的 ElasticJob）。仅处理成功响应中的 low_code 记录，按集群和任务 ID 去重。平台故障时总览提示暂不可用；基线预览和保存均需要成功取数。

- 总览 `GET /api/v1/elastic/overview` 接收集群、资源池、Unix 秒 `start` 和 `end`。以完成时间归属左闭右开周期。实测 JCT 等于 finishTime 减 createdTime；排队 P50 使用 totalQueueTime（秒）。排队详情通过 GET 查询同目录的 `queue-info-metrics`。按北京时间将周期转换为首尾均包含的自然日，传入 `startDate`、`endDate` 和 `clusterName`，覆盖集群全部资源池。任务数取 `queueTaskCount`，普通和弹性调度的时长（按分钟）及 GPU 数分别相加。查询失败或无匹配记录时详情显示空值。
- 服务端通过 `DLROVER_GPU_UTILIZATION_URL` 兼容旧 GPU 接口。配置 `DLROVER_PROMETHEUS_URL` 后，集群总览和基线快照优先使用 Prometheus 的 `/api/v1/query_range`，按所选周期执行 `avg(avg by (instance, id) (npu_chip_info_hbm_utilization))`。统计范围为该数据源中的全部设备。周期均值取有效采样点的平均，缺失点为 null，覆盖率为有效点占比。未配置 Prometheus 和旧接口时使用模拟数据。
- GPU 平均使用率趋势按当前周期、基线周期上下分图，各自使用实际起止时间、周期均值和资源采样。默认统一纵轴，可取消统一或隐藏基线。周期重叠提示按重叠时长占当前周期时长的百分比计算。新基线的 `metrics.gpu_markers` 保存已完成的扩缩容事件时间、类型和任务名，旧快照缺少明细时不补画事件。
- 趋势悬浮框可展示同一采样时刻的资源数量。使用 Prometheus 时，集群 GPU 总数按 `job="npu-exporter"` 的 HBM 指标中可见的 `(instance, id)` 去重计数，已分配 GPU 数量在相同范围内额外筛选 `pod_name!=""`。有设备上报且无业务 Pod 绑定时已分配数为 0，无采样时显示「暂无数据」。任务数可将 `DLROVER_GPU_RESOURCE_QUERY` 设置为已部署的资源统计指标或 PromQL 表达式，查询范围须与使用率指标一致。结果以 `resource_stat` 标签区分 `running_jobs` 和 `queued_jobs`，每项返回一条非负整数时间序列。旧 GPU 接口可在响应中附带与 `gpu_series` 等长、逐项对齐的 `resource_series` 对象数组，对象可包含 `total_gpus`、`allocated_gpus`、`running_jobs`、`queued_jobs`。未采集的数量显示「暂无数据」。
- 有效次数统计指定范围内 DLRover 执行完成且收益评估已采纳的调整计划。通过 ElasticJob 的 `low_code_platform_task_id` 标签关联平台 taskId；无唯一关联时只展示平台生命周期和排队信息。事件数据为已记录次数。
- 基线预览与保存使用相同数据源和选定基线周期。快照内容在保存时发生变化会要求重新预览。高开平台暂未接入。

## 生命周期上报排查

按同一个 `job_uid` 关联 Master 和 Dashboard 日志，并对照请求时间与上报状态。

- Master 的 `Lifecycle terminal queued` 表示已生成终态。`Lifecycle delivery failed` 包含重试序号、HTTP 状态码和允许记录的响应错误码。`Lifecycle terminal delivery exhausted` 表示终态发送次数已用尽。
- 收到 422 时，查看 Dashboard 的 `Dashboard rejected record` 中的 `reason` 和 `at`。出现 `Job identity conflict` 时，对比 `db_cluster`、`incoming_cluster` 以及两端的命名空间。运行中的 Master 会复用启动时的身份信息，直接修改数据库中的集群名会导致后续快照被拒绝。
- 收到 503 时，查看同一时段的 `MySQL failure`，查看 `reason` 中的数据库报错原因。无法安全提取原因时仅显示异常类型。结合 Server 日志中的 `operation` 和 `job_uid` 定位请求。
- 收到 200 且 `changed=False` 时，检查是否为重复请求或过期快照。手动刷新后，查看 `Kubernetes sync skipped` 和 `Kubernetes reconciliation complete` 确认补偿同步范围及匹配数量。
