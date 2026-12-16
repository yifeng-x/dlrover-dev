# 垂直弹性收益看板数据来源与取数流程

本文按仓库当前实现梳理真实 API 模式下的集群总览、历史基线和单任务分析。集群总览在请求时合并低开平台完成任务、MySQL 弹性事件和设备监控数据。单任务分析以 ElasticJob UID 为主键，读取 MySQL 中的组件生命周期和评估事件，再查询 Prometheus 中的 GPU 分配历史。线上地址、采集范围和 mock 开关以实际部署为准。

## 1. 原始来源、采集接口与数据去向

| 原始提供方 | 调用方与接口 | 接口提供的数据 | 去向与用途 |
|---|---|---|---|
| 低开平台完成任务服务 | 看板后端请求 `GET ${DLROVER_LOW_CODE_BASE_URL}/api/metrics-manage/v1/finished-task-list`，参数为 `startDate`、`endDate`（北京时间自然日）和可选的 `clusterName` | `taskId`、`taskName`、`taskSource`、`clusterName`、`resourcePool`、`scheduleType`、`createdTime`、`finishTime`、`lastQueueTime`、`totalQueueTime` | 总览的任务样本、JCT、排队统计和基线预览。成功关联后更新组件作业的平台时间、累计排队秒数和资源池。[低开适配器](../../dlrover/dashboard/elastic/low_code.py) |
| DLRover Master 生命周期 | Master 向看板 `POST /api/v1/elastic/job-snapshots`。可设置 `DLROVER_MASTER_LIFECYCLE_URL`，也可从标准事件地址推导 | 组件 UID、名称、集群、namespace、任务类型、平台任务 ID、弹性开关、作业状态、组件起止时间、生命周期观测时间 | 登记或更新 MySQL `jobs`。组件起点取 ElasticJob 创建时间，终点取组件确认的完成时间。[生命周期上报](../../dlrover/python/master/monitor/job_lifecycle.py) |
| DLRover Master 调整计划和执行过程 | Master 先写结构化日志，再向 `DLROVER_ELASTIC_EVENT_URL` 指向的 `POST /api/v1/elastic/events` 异步投递 | 作业身份、`event_id`、`request_id`、`plan_id`、时间、触发源、动作、调整前/目标/最终资源、执行阶段、训练恢复、收益预测和探索结果 | 写入 MySQL `elastic_events`。用于聚合计划、计数、中断耗时、吞吐窗口及单次收益。异步队列和重试次数有限，事件统计只覆盖已收到的记录。[事件生产](../../dlrover/python/master/monitor/vertical_events.py) · [投递客户端](../../dlrover/dashboard/elastic/client.py) |
| Kubernetes ElasticJob | 看板同步线程用本 Pod 的 ServiceAccount 调用 `GET /apis/elastic.iml.github.io/v1alpha1/namespaces/{namespace}/elasticjobs` | CR 的 UID、名称、配置、创建/删除时间、状态条件和完成时间 | 按 UID 对账本地训练集群中的候选作业，更新 MySQL 中的状态。完整列表确认运行任务已消失时可标为已取消。[Kubernetes 对账](../../dlrover/dashboard/elastic/kubernetes_jobs.py) |
| 设备 exporter → Prometheus | 看板请求 `GET ${DLROVER_PROMETHEUS_URL}/api/v1/query_range` | 原始指标 `npu_chip_info_hbm_utilization`，按设备聚合后的时间序列 | 集群“GPU 平均使用率”、趋势、覆盖率和基线快照。当前指标测量 **NPU HBM 利用率**，查询范围为该 Prometheus 中所有匹配设备。[集群查询](../../dlrover/dashboard/elastic/prometheus.py) |
| 集群 GPU 兼容 HTTP 服务 | 未配置 Prometheus 时，后端可请求 `GET ${DLROVER_GPU_UTILIZATION_URL}`，参数为集群、资源池和起止时间 | `gpu_utilization`、`gpu_series`，可选 `gpu_coverage` 和来源标记 | 直接采用提供方返回的周期均值和序列。两种来源均未配置时使用内置 mock；已配置来源查询失败时报告依赖错误。[来源优先级](../../dlrover/dashboard/elastic/overview.py) |
| Kubernetes Worker Pod → Master → Prometheus | Master 周期性读取 Pod，将 GPU 分配观测暴露在 `/metrics`；Prometheus 抓取，看板通过 `GET /api/v1/query_range` 查询 | `dlrover_master_running_worker_allocated_gpus`、`dlrover_master_worker_gpu_observation_valid`、`dlrover_master_worker_gpu_observed_timestamp_seconds` | 单任务运行 Worker 已分配 GPU 数曲线，单位为张。[采集说明](../../dlrover/dashboard/elastic/README.md) · [查询解析](../../dlrover/dashboard/elastic/prometheus.py) |
| Master 最近一次收益评估 → Prometheus | 作业缺少持久化评估时，看板调用 `GET /api/v1/query`，查询 `dlrover_master_vertical_benefit_*` | 评估阶段、目标、工作量单位、来源、观测时间、有效性、当前/候选吞吐、时间收益、GPU 秒收益和收益率 | 补任务级最近评估摘要。事件中已有负收益或无效评估时保留原记录；逐计划历史及吞吐窗口仍取自事件。[即时查询](../../dlrover/dashboard/elastic/prometheus.py) · [补取条件](../../dlrover/dashboard/elastic/aggregate.py) |
| SwanLab 训练标量 | 启用独立训练数据源时，Master 向 `DLROVER_SWANLAB_HTTP_URL` 调用 `POST /metrics/scalar/by-task-name`，提交 `taskId` 和 `taskScalarList` | 各 key 的 `scalarMetricsList`，含值 `data`、采样时间 `createTime`、`index` 和 `epoch`。默认读取训练步数、目标总步数和 global batch size | Master 生成稳定训练窗口和当前吞吐，将证据随评估事件上报。使用完整收益快照模式时，训练窗口可由收益证据服务一并提供。[标量接口契约](vertical-elastic-benefit-http-cn.md) |
| 收益证据服务与 DLRover 资源计划 | Master 请求 `POST ${DLROVER_BENEFIT_HTTP_URL}`，携带作业、计划、当前和目标资源；部署可使用 `/benefit/snapshot`，也可经 Brain 对接上游 | 服务返回候选吞吐及证据、切换耗时、重放工作量、切换 GPU 秒、可调度性、约束以及可选的受影响作业预测。当前/目标 Worker 数和每 Worker 卡数由 DLRover 提供 | Master 计算调整的预计收益并上报。看板通过事件消费证据。[接口契约](vertical-elastic-benefit-http-cn.md) · [收益计算](../../dlrover/python/master/resource/benefit.py) |
| ConfigMap、操作人和后端时钟 | 看板读取 `DLROVER_FILTER_OPTIONS_FILE`，默认 `/etc/dlrover/dashboard/filter-options.yaml`；页面提交查询范围及基线表单 | 集群与资源池映射；基线名称、类型、场景确认和策略版本；服务端生成的统计截止时间 | 驱动筛选器、运行中耗时和基线快照。筛选选项来自配置文件，设备时序实际覆盖范围取决于监控查询。[筛选配置](../../dlrover/dashboard/elastic/filter_options.py) · [基线生成](../../dlrover/dashboard/elastic/baselines.py) |

### MySQL 的三张表

| 表 | 主键和主要内容 | 读取场景 |
|---|---|---|
| `jobs` | 组件 `uid` 为主键。组件侧 `submitted_at/completed_at` 与平台侧 `platform_submitted_at/platform_completed_at` 分列保存，另含作业状态、平台映射、排队秒数、资源池和开关 | 组件任务列表、作业身份关联、单任务时间口径、基线场景校验 |
| `elastic_events` | `event_id` 唯一去重，按 `job_uid`、`occurred_at`、`seq` 检索，`payload` 保存原始事件和证据 | 当前周期执行统计、任务事件详情、吞吐窗口、单任务 JCT 基线估算 |
| `cluster_baselines` | 基线 ID、类型、名称、集群/池、周期、创建时间、`metrics_snapshot` 和完整 `payload` | 已确认历史基线的指标、序列和来源 |

周期性 GPU 观测保存在 Prometheus。低开平台的全量完成任务清单按查询周期实时拉取，组件库只回写成功关联的字段。[生产服务入口](../../dlrover/dashboard/elastic/__main__.py) · [MySQL 表结构](../../dlrover/dashboard/elastic/schema.sql)

## 2. 看板 API 目录

下表各路径共用前缀 `/api/v1/elastic`。前端使用组件 UID 打开单任务详情。[后端路由](../../dlrover/dashboard/elastic/server.py) · [前端调用](../../web/elastic-dashboard/src/api.ts)

| 方法和路径 | 输入 | 返回或写入 |
|---|---|---|
| `GET /filter-options` | 无 | 集群及去重后的资源池列表。文件缺失返回空列表，格式错误返回 503。 |
| `GET /overview` | `cluster`、可选 `resource_pool`、Unix 秒 `start/end` | `metrics` 周期指标、`jobs` 平台完成任务、`activity` 按组件 UID 索引的弹性执行统计。可同步回写已匹配任务的平台字段。 |
| `POST /task-sync`、`GET /task-sync` | 集群、池、可选 `history_day`，POST 可传 `force` | 发起或复用同步，查询状态和最近成功时间。同步状态在进程内，更新后的任务字段持久化。 |
| `GET /jobs` | 可按 `job_type`、`cluster`、`resource_pool` 过滤 | 组件作业列表，含身份、状态、时间来源、平台映射、开关、排队秒数和可计算的耗时。 |
| `GET /jobs/{uid}/dashboard` | 组件作业 UID | `job`、`jct`、`latest_evaluation`、执行计数 `summary`、`series.points` GPU 点、`series.windows` 吞吐窗口、`events` 和 `missing_data`。 |
| `POST /baselines/preview` | 名称、类型、范围、场景确认，弹性基线还需策略版本 | 按同一统计口径计算的预览快照、截止时间 `cutoff` 及摘要 ID。 |
| `POST /baselines`、`GET /baselines` | POST 携带表单、`preview_id`、`preview_cutoff`；GET 按集群、类型和资源池筛选 | POST 复算、比对摘要后一致才保存，GET 返回已冻结快照。 |
| `POST /job-snapshots`、`POST /events` | Master 生命周期或结构化事件 JSON | 返回记录确认，分别更新任务或追加去重后的事件。 |
| `GET /jct-statistics` | 可按集群、namespace、提交时间区间和弹性开关过滤 | 组件任务库的状态、样本覆盖和 JCT 分布。此接口按提交时间选样；总览走 `/overview`，按平台完成时间选样。 |

## 3. 集群总览的取数与计算

1. **选取完成任务。** 后端将周期边界转换为上海时区的 `YYYY-MM-DD HH:mm:ss`。只接受低开平台 `returnCode=SUC0000` 且 `body` 为数组的响应，按 `taskSource=low_code`、集群、资源池和 `start ≤ finishTime < end` 再次过滤，按 `taskId` 去重。跨日任务归到完成所在周期。当前没有高开完成任务适配器。[低开适配器](../../dlrover/dashboard/elastic/low_code.py)
2. **关联平台和组件身份。** 在同一集群用组件的 `platform_task_id` 匹配平台 `taskId`，缺少平台映射时尝试组件 UID。显式映射来自 ElasticJob 的 `metadata.labels.low_code_platform_task_id`。仅对唯一匹配且类型兼容的弹性调度任务回写平台字段。未匹配的完成任务仍可贡献总览 JCT。普通调度映射为 `Common`，弹性调度映射为 `ElasticJob`；弹性开关和是否实际执行调整分别取数。[任务分类](../../dlrover/python/common/job_classification.py) · [关联与回写](../../dlrover/dashboard/elastic/overview.py)
3. **按计划统计调整。** 后端选取与范围相交的组件任务，读取截止时刻以前的事件并归并计划。任务明细按任务完成时间归属周期，完成调整按计划起点归属周期。因此仍在训练的作业也可能贡献当期有效调整次数。[总览聚合](../../dlrover/dashboard/elastic/overview.py)
4. **获取设备曲线并合并结果。** Prometheus 执行 `avg(avg by (instance, id) (npu_chip_info_hbm_utilization))`。周期内建立最多约 240 个等距点，仅接受 0～100 的值。均值取有效点平均，覆盖率取有效点数除以网格点数。该 PromQL 没有集群或资源池标签过滤；多个训练集群共用监控源时，页面所选池与曲线实际范围可能不同。[查询实现](../../dlrover/dashboard/elastic/prometheus.py)

| 展示项 | 计算及缺失规则 |
|---|---|
| 完成任务数、有效样本数、平均 JCT | 总任务数取筛选后的完成任务数。提交、完成时间有效，且完成不晚于截止时刻时计入有效样本。单任务 JCT 为完成时间减提交时间，平均值取有效样本算术平均。接口还返回 nearest-rank 法计算的 JCT P50、P95。 |
| 排队时长 P50 | 对有效、非负的 `totalQueueTime` 取中位数，包含 0；偶数个样本取中间两项平均。`lastQueueTime` 表示时间点。 |
| 排队任务数、排队总时长、等待 GPU 数 | 统计本期完成且累计等待大于 0 的任务数，累计等待分钟为所有有效排队秒数之和除以 60。任一任务缺有效等待时间，前两项总量为空，P50 仍使用有效样本。等待 GPU 数缺少原始字段，返回空。实时排队积压不能由完成任务接口还原。 |
| GPU 平均使用率及趋势 | 当前周期取所选提供方，历史周期取已冻结基线中的均值和序列。缺测点保留为空。 |
| 有效弹性次数及明细 | 计划起点在周期内、执行状态为 `completed`，且结论为 `accepted`（探索已采纳）或 `prediction_passed`（调整前预测通过）才计 1 次。同一计划多个阶段合计一次。任务活动另含开始执行、失败尝试、已完成扩容、缩容及调整次数。 |
| 基线对比 | 平均 JCT 显示 `(当前 − 基线) / 基线 × 100%`；设备利用率显示百分点差；排队 P50 显示分钟差。基线为零时相对变化率为空。 |

[统计实现](../../dlrover/dashboard/elastic/jct.py) · [总览指标与任务明细](../../dlrover/dashboard/elastic/overview.py) · [前端比较与显示](../../web/elastic-dashboard/src/Baselines.tsx)

## 4. 单任务分析的取数与计算

进入任务页或刷新时，前端先发起任务同步。首次通常回看 24 小时，此后从上次成功时间向前重叠 300 秒，可追加指定历史日。同范围在途请求复用，成功状态可复用 300 秒，显式刷新可绕过成功缓存。平台数据同步后，仅对匹配本地 `DLROVER_CLUSTER`、仍在运行且缺平台完成时间的 ElasticJob 按 namespace 对账。API 列表异常或分页未取全时，本轮失败并保留此前的成功时间。前端再取任务列表，以 UID 打开详情。[同步实现](../../dlrover/dashboard/elastic/task_sync.py) · [前端同步](../../web/elastic-dashboard/src/useTaskSync.ts)

| 展示项 | 获取、计算与缺失处理 |
|---|---|
| 作业状态、起止时间、运行耗时及实测 JCT | 优先取合法的平台起止时间，否则使用组件起止时间并标明 `timing_source=component`。运行中展示查询时刻减起点；成功完成且时间有效时展示终点减起点。保留失败和取消状态。[时间选择与聚合](../../dlrover/dashboard/elastic/aggregate.py) |
| 单任务基线 JCT | 读取首次调整执行前的 `evaluated` 事件，取首个满足稳定、可比、起止同代且单位为 steps 的有效窗口。平均步速为步数差除以采样秒数差。基线为“目标总步数 ÷ 平均步速 + 启动前等待秒数”；等待时间使用 `workers_started_at − submitted_at`。缺少合法等待证据时可返回步数和速度，完整基线为空。[估算实现](../../dlrover/dashboard/elastic/jct.py) |
| 单任务 JCT 改善率 | `(估算基线 JCT − 实测 JCT) / 估算基线 JCT × 100%`。前端在只有组件时钟时展示组件耗时，改善率留空。[页面显示条件](../../web/elastic-dashboard/src/App.tsx) |
| 运行 Worker GPU 张数 | Master 约每 10 秒按 owner UID 匹配 Pod，按 Pod UID 去重，对 Running、未标记删除且训练容器在运行的 Worker 累加加速器分配数。包含空闲但已分配的卡，MIG 按实例数计。看板查询以 `cluster + namespace + job_uid` 匹配，覆盖提交至完成或当前，起点缺失时取最早事件或最近一天。[采集说明](../../dlrover/dashboard/elastic/README.md) |
| GPU 曲线有效性 | 网格间隔至少 10 秒，最多 2,000 点。同一抓取目标的有效标志须为 1，观测年龄须为 0～30 秒，卡数须为非负整数。多目标取最新观测，同刻冲突、过期或缺测时留空；确认零分配才返回 0。[时序解析](../../dlrover/dashboard/elastic/prometheus.py) |
| 当前及候选吞吐 | 从持久化 `evaluated` 记录读取单位、窗口起止、当前吞吐、候选吞吐和来源。仅输出单位匹配且时间与吞吐有效的窗口。当前吞吐对应观测区间，候选值绘在评估时刻。窗口之间允许缺口。[窗口提取](../../dlrover/dashboard/elastic/aggregate.py) |
| 调整方向、资源和执行阶段 | 按 `plan_id` 归并，利用 `request_id` 关联建计划前的请求。用目标与原总卡数差判定扩缩容，分别显示计划目标和最后实测卡数。阶段时间取 checkpoint、替换 Worker、调参、进程就绪、控制完成、重启、训练恢复等原始记录。旧版延迟上报的 checkpoint 完成时刻可标为上界。当前原/新预计完成时刻字段为空。[计划聚合](../../dlrover/dashboard/elastic/aggregate.py) |
| 中断耗时和恢复依据 | 起点取开始保存 checkpoint。终点优先取 `training_recovered`，其次取 `workers_restarted`，执行已完成时还可取 `control_completed`。界面分别标注训练进度、进程重启或控制估算依据。缺端点或时间倒置时留空。[中断计算](../../dlrover/dashboard/elastic/aggregate.py) |
| 评估结论、收益率和有效次数 | 从各计划最近评估读取目标、阈值、单位、来源及预测/探索结果。任务级最近评估优先读事件，缺失时才查询 Prometheus。单任务有效次数以该 UID 的整个已记录事件集计算，列表筛选不影响总数。事件完整性标为 `complete=false`，无记录时前端显示缺失。[任务汇总](../../dlrover/dashboard/elastic/aggregate.py) · [页面计数](../../web/elastic-dashboard/src/App.tsx) |

### 单次预测收益的输入和公式

Master 使用平台任务 ID 请求训练标量，按采样批次对齐数据，结合训练代次、预热和恢复边界选择稳定窗口。默认读取 `train/global_step`、`train/total_steps`、`train/global_batch_size`。启用固定 batch 假设时，可映射到 `global_step`、`max_steps`、`train_speed`；上报的速度用于核对，计算当前吞吐仍采用窗口步数差和采样时间差。[训练接口约定](vertical-elastic-benefit-http-cn.md)

| 变量 | 原始来源与含义 |
|---|---|
| W、q0 | 稳定窗口提供剩余工作量 W（目标减已完成量）及当前吞吐 q0。 |
| q1 | 收益证据服务提供候选保守吞吐及可追溯的 trial、profile 或 history 证据。探索路径可使用调整后的实测观测。 |
| D、R、C | 证据服务提供切换损失时间上界 D（秒）、重放工作量上界 R、切换资源开销上界 C（GPU·秒）。 |
| G0、G1 | DLRover 当前与目标配置分别按 Worker 数 × 每 Worker 卡数计算总卡数。 |

保持原配置的预计剩余时间为 `T0 = W / q0`，调整后为 `T1 = D + (W + R) / q1`。时间收益为 `T0 − T1`。对应的 GPU·秒分别为 `G0 × T0` 和 `C + G1 × (W + R) / q1`，两者之差除以 3600 得到节省的 GPU 卡时。收益率按所选目标的收益除以对应基线计算；Master 另校验资源可调度性、最大延迟、截止时间和最小收益比例。`cluster_jct` 目标还需要受影响任务的权重及调整前后剩余完成时间。各次预测可能涵盖相同剩余工作量，整项任务的 JCT 改善率单独按任务起止时间计算。[公式与判定](../../dlrover/python/master/resource/benefit.py) · [收益字段清单](vertical-elastic-benefit-current-metrics-cn.md)

## 5. 历史基线、演示及缺失数据

**集群历史基线。** 操作人选择已结束的周期并确认场景。后端复用总览的取数和计算逻辑，要求周期内有完成任务，且相关任务的开关可确认。关闭弹性的基线要求开关关闭且无调整执行记录；开启弹性的基线要求至少一项任务明确开启弹性，并提供策略版本。预览返回统计截止时间和规范化快照的 SHA-256 摘要。保存时按原截止时间复算，摘要不一致返回 409。此后读取 MySQL 快照，保留创建时的指标、序列及来源。单任务基线 JCT 则来自任务自身首次调整前的训练证据，见第 4 节。[基线实现](../../dlrover/dashboard/elastic/baselines.py)

**演示和联调。** 前端演示模式使用本地样例，演示基线保存在浏览器。真实 API 模式下，各条链路仍可独立使用模拟输入。低开接口可用 `DLROVER_LOW_CODE_MOCK=true` 切到测试地址，默认本地接口为 `GET /api/metrics-manage/v1/finished-task-list`；内置 GPU mock 生成确定性的 24 个点，也提供 `GET /api/v1/elastic/mock/gpu-utilization`；Master 的训练或候选证据可使用 fixture。核对生产收益时应区分集群利用率的 `gpu_source`、评估的 `data_source` 和任务时间的 `timing_source`，并核对低开接口的 mock 开关。[演示数据](../../web/elastic-dashboard/src/demo.ts) · [低开 mock](../../dlrover/dashboard/elastic/mock_low_code.py) · [联调说明](elastic-dashboard-real-job-vscode-deployment-cn.md)

**缺失与零值。** 已完成任务查询失败时，总览无法计算该周期；已配置的集群 GPU 来源失败时，总览也会报告依赖错误。单任务 GPU 时序查询失败时，其他任务信息仍可返回，原因列在 `missing_data` 中。前端以空点或“—”表示无有效证据；真实零等待、零分配与缺测有不同含义。[总览聚合](../../dlrover/dashboard/elastic/overview.py) · [单任务缺失说明](../../dlrover/dashboard/elastic/aggregate.py)
