# 弹性收益看板前后端详细设计

集群总览按集群、资源池和时间范围，将当前周期与人工确认并保存的基线周期比较。弹性任务分析按组件任务 UID 复盘训练过程，将一次调整的预测、执行和恢复证据放在同一个事件中。本文以当前工作区实现为准，拟建的任务画像接口另见[历史任务画像详细设计](elastic-benefit-historical-task-profile-cn.md)。

## 1. 系统边界和数据来源

| 数据 | 提供方和标识 | 消费位置 |
| --- | --- | --- |
| 集群、资源池选项 | Dashboard 读取挂载的 ConfigMap；前端通过 filter-options 刷新 | 两个页签的筛选框 |
| 平台完成任务、排队时长 | low_code 已完成任务接口，以集群和平台 taskId 识别。high_code 暂无对应适配 | 集群 JCT、排队、任务明细、基线预览；同步时补充组件侧平台时间 |
| 作业类型、开关、生命周期 | Master 快照登记到 jobs；本地 Kubernetes 对账补充被删除等运行状态 | 弹性任务列表、组件 UID 映射、开关状态 |
| 调整执行与收益评估 | Master 上报到 elastic_events，按计划归并 | 集群有效弹性总次数、单任务趋势与事件详情 |
| 集群 GPU 使用率 | 独立 GPU 接口；未配置时生成确定性的 mock 数据 | 使用率卡片、趋势、基线快照 |
| 任务 GPU 数与训练吞吐 | Prometheus 中运行 Worker 分配卡数及有效性指标；评估证据中的训练窗口和候选吞吐 | 单任务趋势。卡数、繁忙率和训练速度分别使用张、百分比和工作量/秒 |

```mermaid
flowchart LR
    Master[DLRover Master] -->|生命周期与弹性事件| API[Dashboard API]
    API <--> DB[(jobs / elastic_events / cluster_baselines)]
    API --> Low[低开完成任务接口]
    API --> GPU[集群 GPU 使用率接口]
    API --> Prom[Prometheus]
    API --> K8s[Kubernetes 对账]
    Cluster[集群总览] --> API
    Task[弹性任务分析] --> API
```

任务关联仅在同一集群内进行。优先按组件的 platform_task_id 匹配平台 taskId，缺少映射时尝试组件 UID。只有唯一匹配才回写平台时间和资源池；同名重跑仍保留独立的运行。低开“弹性调度”映射为 ElasticJob，“普通调度”映射为 Common。任务类型、弹性开关和实际调整结果是三个独立字段。[关联与聚合](../../dlrover/dashboard/elastic/overview.py) · [任务分类](../../dlrover/python/common/job_classification.py)

## 2. 集群总览的查询和指标

真实 API 模式使用半开区间 `[start,end)`。低开适配器将 Unix 时间转换为上海时区的 `YYYY-MM-DD HH:mm:ss`，通过 GET 发送 cluster、resource_pool、startDate、endDate。仅接受成功码 SUC0000 及数组 body，按 taskSource、集群、资源池和 **finishTime** 再次过滤，按 taskId 去重。跨日任务在完成的周期计入 JCT。最近 24 小时、最近 7 天和自定义范围共用这一规则。[低开适配器](../../dlrover/dashboard/elastic/low_code.py)

| 指标 | 当前值的计算 | 与基线比较及解释 |
| --- | --- | --- |
| 平均 JCT | 有效已完成样本的 finishTime − createdTime 的算术平均。要求提交、完成时间有效且完成时间不晚于统计截止 | 差值除以基线值，显示较基线上升或下降百分比。基线为零或缺失时无法计算变化率。卡片保留有效样本/总任务数。 |
| GPU 平均使用率 | 后端读取独立接口的 gpu_utilization、gpu_series 和可选 gpu_coverage。值域为 0～100，允许缺测 | 56% → 72% 为上升 16 个百分点。真实接口的平均值由提供方给出；内置 mock 对生成的 24 个点取平均。 |
| 排队时长 P50 | 对有非负 totalQueueTime 的完成任务取中位数，包括零；偶数个样本取中间两项平均 | 当前与基线的绝对差换算为分钟。JCT 的 P50、P95 使用 nearest-rank，两种分位数算法在偶数小样本上可能给出不同结果。 |
| 有效弹性总次数 | 按计划计数。事件起点在周期内，执行完成，且结论为 accepted 或 prediction_passed | 显示次数。一次调整的多个阶段合计一次，同一任务两次合格调整计两次。prediction_passed 表示调整前评估通过，不能据此认定事后实测收益为正。 |

排队情况区域还展示三个量。**排队任务数**为周期内完成且累计排队秒数大于零的任务数，**排队总时长**为该批任务累计排队秒数之和除以 60。只要有任务缺少有效排队时长，这两个总量就返回空。**排队等待总 GPU 数**目前无原始字段，返回空。完成任务接口无法回答“此刻还有多少任务在排队”。

事件按调整起点归属周期，任务明细按完成时间归属周期。因此，一个仍在运行的任务可能已贡献一次有效弹性，却还没有出现在该周期完成任务列表中。评估整体收益时，应同时核对任务构成、资源池范围、基线时长和 mock 来源。周期差异描述观测变化，单项任务的因果归因需要可比对照。

## 3. 基线预览、确认与持久化

1. 页面先选基线类型，再按集群和资源池读取历史快照。资源池为“全部”时列出当前集群该类型的所有基线，并标注所属资源池。当前周期仍按已选范围查询，比较单池基线与全部资源池时需留意覆盖差异。
2. 右侧抽屉填写名称、类型、已结束的起止时间并确认场景。弹性基线另需策略版本。点击“计算预览”后，服务端使用与集群总览相同的 period_metrics 计算快照，并记录统计截止时间 cutoff。
3. 非弹性基线要求任务开关可确认且关闭，周期内没有开始执行或已完成的调整。ElasticJob 关闭开关且无执行记录时可以纳入。弹性基线允许混合普通任务，但至少有一个任务明确开启弹性。开启后尚未扩缩容同样可以创建弹性基线。两类基线都要求周期内存在完成任务。
4. 服务端对规范化快照计算 SHA-256，返回预览 ID。保存时携带 preview_id 和 preview_cutoff，服务端重新计算；摘要一致才入库，数据变化返回 409，用户重新预览。历史快照保存当时的指标和来源，后续查看不重新调用提供方。没有基线时可查看当前周期并手动创建，首次查询不会自动冻结基线。

[基线校验及摘要计算](../../dlrover/dashboard/elastic/baselines.py) · [保存入口](../../dlrover/dashboard/elastic/server.py)

## 4. 弹性任务分析

### 4.1 按需同步与读取

进入页签或刷新会触发 task-sync，任务选择器从组件数据库按 ElasticJob、集群、资源池读取，仅显示作业名，内部用 UID 选中。单副本 Dashboard 内置一个同步工作线程。同一范围内的在途请求复用；成功结果在 300 秒内可复用，显式刷新可绕过成功缓存。首次同步通常回看 24 小时，增量同步从上次成功时刻向前重叠 300 秒，必要时追加指定历史日。平台匹配后，仅对显式配置的本地集群按命名空间对账。Kubernetes 列表异常或不完整时同步失败，保留前次成功时间，避免把查询失败当作任务消失。[按需同步](../../dlrover/dashboard/elastic/task_sync.py) · [Kubernetes 对账](../../dlrover/dashboard/elastic/kubernetes_jobs.py)

### 4.2 任务运行概览

| 展示项 | 证据与计算 |
| --- | --- |
| 基线 JCT | 从首次资源调整执行前的 evaluated 记录选取稳定、可比、同训练世代且单位为 steps 的窗口。平均速度 = 完成步数差 / 窗口秒数。基线 = 总 steps / 平均速度 + 启动前等待时间，等待时间使用 workers_started_at − submitted_at。缺少可靠的等待证据时可以保留步数和速度，但不能给出完整基线。 |
| 运行耗时、实测 JCT | 运行任务展示从提交到当前的耗时。成功完成且时间有效时计算完成时间 − 提交时间。合法平台起止优先；只有组件时钟时页面标注组件观测口径。 |
| JCT 改善率 | （基线 JCT − 实测 JCT）/ 基线 JCT × 100%。要求有可用基线和可比实测值。例如基线 120 分钟、实测 96 分钟，改善率为 20%。 |
| 有效弹性次数 | 对该任务整个事件集应用完成状态与评估结论的联合条件。事件列表的关键词、最近十分钟等筛选不改变任务级计数。缺少记录且完整性未知时显示缺失。 |

“本次收益率”描述所选调整在其目标、剩余工作量及开销假设下的评估。前端在事件详情的“评估依据”中展示判定指标、阈值、窗口和数据来源。不同调整可能针对同一批剩余工作量，不将预测收益相加为整项任务的 JCT 改善。[JCT 算法](../../dlrover/dashboard/elastic/jct.py) · [任务概览与证据展示](../../web/elastic-dashboard/src/App.tsx)

### 4.3 事件时序、恢复与中断

原始记录通过 plan_id 归并，并利用 request_id 关联计划建立前的请求。每个计划产出一条事件，含前后资源、执行状态、恢复状态、评估结论、阶段和中断依据。计划目标卡数与最后实测卡数单独保存。RPC 请求带有 manual 动作时展示 manual。

正常执行可依次看到准备、调整前评估、开始保存 checkpoint、checkpoint 完成、替换 Worker、调整训练参数、等待训练进程就绪、控制执行完成、替换进程启动和完成。实际阶段由上报证据决定。旧版本在替换后才上报 checkpoint 完成时，聚合器可将完成时刻标为上界并保存原上报时间，重复完成记录合并。

**中断耗时从开始保存 checkpoint 算起。** 终点优先使用 training_recovered，其次使用 workers_restarted，执行完成时再考虑 control_completed，分别标记 training_progress、worker_processes、control_estimate。后两种精度只到进程或控制阶段。缺任一端点或时间倒置时返回空。[事件聚合与中断计算](../../dlrover/dashboard/elastic/aggregate.py)

### 4.4 训练趋势与交互

默认“弹性事件窗口”定位所选调整的开始与结束；无事件时回到最近 5 分钟，也可选 1、5、10 分钟或自定义范围。事件记录列表使用自己的时间筛选。图上选中被列表隐藏的事件会清除相关筛选并定位详情。

任务图绘制运行 Worker 分配 GPU 数、吞吐、候选证据、中断区间和分行的事件轨迹。空心点标示观测位置，悬停用竖向参考线对齐时刻。Prometheus 查询在同一目标中核对观测有效标记、观测时间及整数卡数。当前实现要求观测年龄在 0～30 秒；最新同刻候选冲突或过期均产生空点。实际抓取间隔接近 30 秒时，抓取抖动可能使部分网格点过期。可从日志的 stale_candidates、conflicting_points 和 missing_points 区分原因，图表保留真实缺口。集群 GPU 趋势则按所选周期展示具体日期时间和使用率，图例区分当前周期与基线。[Prometheus 解析](../../dlrover/dashboard/elastic/prometheus.py) · [任务趋势组件](../../web/elastic-dashboard/src/Trend.tsx)

## 5. API 与存储契约

以下为当前看板主要路由，共用前缀 `/api/v1/elastic`。浏览器请求采用同源凭据，可取消过期请求。任务详情经 schema 和返回 UID 校验后展示。

| 方法与相对路径 | 输入 | 输出或副作用 |
| --- | --- | --- |
| GET /filter-options | 无 | 已配置集群和资源池 |
| GET /overview | cluster、resource_pool、start、end | metrics、平台完成任务 jobs、按组件 UID 索引的 activity |
| GET /baselines | cluster、kind、resource_pool | 已保存基线 items |
| POST /baselines/preview、POST /baselines | 场景、范围、确认信息；保存另带预览凭据 | 预览快照或持久化快照 |
| POST /task-sync、GET /task-sync | 集群、资源池、可选历史日；POST 可指定 force | 请求同步或获取状态；进行中返回的状态可轮询 |
| GET /jobs、GET /jobs/{uid}/dashboard | 列表可按任务类型、集群、资源池过滤；详情指定编码后的 UID | 组件任务列表或 JCT、事件、时序、缺失项 |
| POST /events、POST /job-snapshots | Master 的事件或生命周期 JSON | recorded、inserted；重复快照可返回 HTTP 200 且 inserted=false |

**MySQL 持久化。** jobs 以 uid 为主键，保留组件/平台起止时间、生命周期观测时间、平台任务标识、开关及排队秒数。elastic_events 用 event_id 去重，以 job_uid、occurred_at、seq 检索同秒记录。cluster_baselines 保留基线 ID、名称、类型、集群、资源池、起止时间、指标 JSON、创建时间及完整 payload。三表结构化时间列按 Unix 整数秒保存；事件 JSON 内的证据及计算耗时可有小数。新库使用建表脚本，旧库按原结构选择迁移脚本。[MySQL 建表 SQL](../../dlrover/dashboard/elastic/schema.sql) · [整数秒迁移](../../dlrover/dashboard/elastic/migrate_integer_seconds.sql) · [部署说明](../../deploy/elastic-dashboard/README.md)

## 6. 联调、异常与验收

浏览器演示模式从前端样例加载，基线保存在浏览器本地。验证 Master、数据库和真实 API 链路时应选择 API 模式，并仅模拟尚未对接的数据源。低开使用 DLROVER_LOW_CODE_FINISHED_TASK_URL；启用 DLROVER_LOW_CODE_MOCK=true 时切换到测试 URL。GPU 来源独立配置 DLROVER_GPU_UTILIZATION_URL，留空使用内部 mock；若已配置的接口调用失败，则返回依赖错误。模拟 GPU 值可以验证页面流程，无法证明集群实际利用率得到改善。

| 验收场景 | 预期及定位入口 |
| --- | --- |
| 提交并完成一个关闭弹性的 ElasticJob | 平台时间有效时进入 JCT 样本；明细分别显示任务类型和开关；无执行记录时不贡献有效次数。 |
| 同名任务重跑，新运行包含一次合格扩容 | 按 UID 分析；同一计划在事件轨迹显示多个阶段，任务和集群各按自己的统计窗口计一次。 |
| 全部资源池下选择保存过的单池基线 | 列表可见基线及资源池归属；切换类型或集群后重新查询。 |
| 预览后提供方补录完成任务 | 重算摘要不同则返回 409 并要求重新预览；旧基线仍可查询。 |
| 周期无完成任务、平台不可达、数据库不可达 | 无样本的总览可返回缺失 JCT，创建基线返回 422。预览依赖异常返回 503，区分 LOW_CODE_TASKS_UNAVAILABLE、GPU_UTILIZATION_UNAVAILABLE、BASELINE_STORAGE_UNAVAILABLE。 |
| 调整时没有吞吐或没有新的 GPU 观测 | 任务图保留空段。对照 Master 原始事件、任务详情响应和 Prometheus 网格点，再判断是证据缺失还是显示问题。 |

后端使用 DLRover 默认日志，按 operation、cluster、pool、job_uid、统计周期和状态定位。前端请求失败时在控制台记录操作名、路径、HTTP 状态；基线表单可显示后端提供的校验或预览冲突原因。对应测试入口见[基线测试](../../dlrover/dashboard/tests/test_cluster_baselines.py)、[任务同步测试](../../dlrover/dashboard/tests/test_task_sync.py)、[GPU 序列测试](../../dlrover/dashboard/tests/test_elastic_gpu.py)及[趋势交互测试](../../web/elastic-dashboard/src/Trend.test.tsx)。
