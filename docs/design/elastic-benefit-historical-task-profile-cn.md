# 弹性收益历史任务画像详细设计

本文面向收益评估、Dashboard 后端和前端开发者。历史数据有两个读者：Master 在调整前需要候选资源的吞吐证据；运维人员在任务结束后需要解释一次调整是否生效、整项作业是否提前完成。两条链路使用的记录、筛选条件和输出粒度不同。

| 能力 | 实现状态 | 入口与产物 |
| --- | --- | --- |
| 记录探索终态、按可比资源变更复用历史吞吐 | 已实现 | Brain 的 `POST /benefit/snapshot` 和 `elastic_exploration_history` |
| 查询单任务生命周期、各次调整、JCT 及评估证据 | 已实现 | Dashboard 的 `GET /api/v1/elastic/jobs/{uid}/dashboard` |
| 持久化整项任务的画像、版本比较、按 UID 重建 | 拟建 | 本文第 4 至 6 节和附录 DDL；当前部署不需要执行附录 |

## 1. 已实现的数据流

```mermaid
sequenceDiagram
    participant M as DLRover Master
    participant B as Brain
    participant U as 收益证据上游
    participant H as 探索历史库
    M->>B: 请求当前资源与目标资源的证据
    B->>U: 转发快照请求
    U-->>B: 返回训练窗口及候选证据状态
    opt 候选不可用且窗口满足复用条件
        B->>H: 查询同集群、同复用键的有效期内记录
        H-->>B: 最低实测吞吐倍率及其来源
    end
    B-->>M: 快照及可用候选证据
    M->>B: 上报 observe_only 探索终态
    B->>H: 按集群、任务 UID、探索 ID 幂等写入
```

请求含 `exploration.report_result=true` 时进入写入分支。其他请求先访问 `DLROVER_BENEFIT_UPSTREAM_URL`，上游返回 200 后才尝试补充候选吞吐。Master 负责应用收益阈值和执行策略；Brain 返回的候选吞吐只回答“换成该资源配置后可能有多快”。[Brain 实现](../../dlrover/brain/python/server/benefit_history.py) · [收益门禁](../../dlrover/python/master/resource/benefit.py)

## 2. 探索记录如何成为可复用证据

| 字段或条件 | 写入及查询规则 |
| --- | --- |
| 身份 | 联合主键为 `cluster, job_uid, exploration_id`。同名任务可有不同 UID。保存调整前资源、目标资源、报告 JSON 和终态。 |
| 可记录终态 | 策略为 `observe_only`，状态为 ACCEPTED、RETAINED、INCONCLUSIVE、FAILED。相同主键重复收到相同报告及资源视为成功，内容冲突返回 409。 |
| 可复用终态 | 仅 ACCEPTED、RETAINED 可生成复用键，两端吞吐均须有限且大于零。RETAINED 可用于学习吞吐，同时在看板有效次数口径下单独判定。 |
| 观测证据 | 有候选观测时间，至少两个窗口，结果来源为 http，基线训练来源不能为 mock，训练可比标记为 true。两端单位一致，且属于 steps、tokens、samples。候选实际资源等于请求的目标资源。 |
| 训练配方 | 基线上下文与历史上下文相等；命名空间、模板 ID、配置修订和阶段齐全。将命名空间、前后资源、完整上下文、单位、全局 batch 大小及其是否固定进行规范化 JSON 序列化，再计算 SHA-256。集群单独作为查询条件。 |
| 可审计性 | 满足记录条件但证据不足的探索仍可留档，复用键为空。表按集群、复用键和观测时间建索引。 |

## 3. 命中算法、边界与验证

1. 请求不携带探索内容，上游的候选对象恰为 `{"status":"unavailable"}`，训练窗口可比且所用训练来源不是 mock，才进入查询。
2. 当前速率 `q0 = (end.work − start.work) / (end.observed_at − start.observed_at)`。工作量和时间增量均须为正。按当前请求构造复用键。
3. 在同集群、同键、观测时间落入有效期的记录中，取最小的 `candidate_throughput / baseline_throughput`。默认有效期 86400 秒，由 `DLROVER_BENEFIT_HISTORY_MAX_AGE_SECONDS` 配置。倍率相同时优先最近记录，再用任务 UID 和探索 ID 稳定排序。
4. 返回 `throughput_lower = q0 × 倍率` 及 `evidence="history"`、`evidence_id`、`source_job_uid`、`source_cluster`。没有匹配记录时保留上游的 unavailable。这里的下界取自合格历史样本中的最小倍率，不具有统计置信区间的含义。

**算例。** 同一训练配方和资源变更下，两次观察分别得到 10 → 15、12 → 15 steps/s，倍率为 1.50 和 1.25。新任务当前为 8 steps/s，候选估算为 10 steps/s，证据指向第二次探索。若新任务修改了全局 batch 大小，复用键随之变化。即使命中历史记录，剩余训练时间很短时，节省的时间仍可能无法抵消 checkpoint 和恢复开销。

配置了 `DLROVER_BENEFIT_HTTP_TOKEN` 时校验 Bearer 凭据。排查按请求 ID、任务 UID、探索 ID 关联日志。终态重复内容冲突返回 409；数据库操作异常返回 503；上游连接异常返回 502；上游非 200 状态按原状态返回。[历史复用测试](../../dlrover/brain/python/tests/test_benefit_history.py)

## 4. 拟建任务画像的输入与输出

每份画像对应一次任务运行。使用 `job_uid` 读取组件记录，另存集群与平台任务 ID 供关联。画像应支持从一个汇总结果回到具体的计划、评估窗口或来源探索。以下为建议的首版字段和生成规则。

| 数据域 | 输入 | 画像保留的内容 |
| --- | --- | --- |
| 身份及配置 | jobs、平台补录 | 集群、命名空间、资源池、任务类型、弹性开关三态、平台任务 ID。保留开关未知值。 |
| 训练和资源 | 收益证据、资源快照 | 配方修订、阶段、工作量单位、初始与候选资源、实测资源、吞吐窗口、来源。 |
| 调整及收益 | 同一计划的阶段记录与评估 | 尝试、执行完成、有效次数、失败原因。随每次调整保存门禁指标、阈值、结论和证据 ID。不同调整的剩余时间预测可能覆盖同一段训练，禁止直接相加为整项任务的收益。 |
| 运行结果 | 平台起止时间、调整前冻结的评估证据 | 实测 JCT、基线 JCT、改善率与依据。运行中只生成已耗时。时间来源和基线缺失原因随值返回。 |
| 证据质量 | 窗口数、可比性、模拟标记、中断依据 | 为每项派生值保留证据及缺失原因。控制完成、进程重启、训练进展恢复分别标记。 |
| 历史复用 | 候选证据的来源标识 | 保存此次引用的倍率、来源任务和探索 ID。画像可以追溯 Brain 的选择。 |

例如，完成的任务配置了弹性但没有发生调整，有完整事件覆盖时可记录有效次数 0；缺少调整前速度窗口时基线 JCT 和改善率为空。这样既可纳入集群实测 JCT 样本，也能解释单任务页面为何缺少改善率。

## 5. 拟建存储与查询

建议用三张表分别保存当前画像、不可变版本和任务级冻结基线，字段见附录。集群运行基线仍由 Dashboard 的 `cluster_baselines` 保存；选中该基线只影响集群周期对比。画像构建时先确定输入截止时间、任务 UID 和规则版本，再读取任务与事件并按计划归并。按作业串行执行重建，在同一事务内写历史版本并替换当前版本。版本使用独立标识，避免一秒内两次合法更新产生相同版本。迟到事件产生新版本，保留先前结果供复核。

| 拟建接口 | 触发与返回 |
| --- | --- |
| GET /api/v1/elastic/profiles/{job_uid} | 返回 schema 版本、生成时间、规则版本、画像状态和各数据域。记录存在但证据不足时返回 200 并带 missing_data；未知任务返回 404。 |
| GET /api/v1/elastic/profiles | 按集群、命名空间、任务类型、弹性开关和状态筛选。返回任务摘要，详情按 UID 获取。 |
| POST /api/v1/elastic/profiles/rebuild | 内部写入口，指定 job_uid。合并同一任务的在途重建，排队成功返回 202。失败时保留上一次成功版本。 |

拟在任务终态、迟到证据写入或显式重建时刷新画像。前端先加载现有任务看板，再独立查询画像。证据链接显示来源任务、探索 ID 和观测时间。跨任务跳转应遵循与来源任务详情相同的可见范围。

## 6. 验收场景

| 场景 | 预期行为 |
| --- | --- |
| 回放同一终态两次，第三次改动候选资源 | 前两次只留一条记录，第三次报告冲突。 |
| 修改配方、命名空间或加速方向，或历史数据过期 | 此条历史记录无法命中；上游已提供候选值时直接沿用。 |
| mock、探索失败或证据窗口不足 | 合法终态可入历史表，后续查询不会使用该记录估算吞吐。 |
| 并发重建时又收到迟到事件（拟建） | 发布完整版本，输入截止时间可查；下一版包含迟到事件。 |
| 平台时间缺失但探索记录完整（拟建） | 可查探索结论及来源；实测平台 JCT 和依赖它的改善率保留缺失。 |

## 附录　拟建 MySQL 表

以下 DDL 用于方案评审，与现有 [Dashboard 建表脚本](../../dlrover/dashboard/elastic/schema.sql) 分开管理。当前看板的数据流与指标定义见[收益看板前后端详细设计](elastic-benefit-dashboard-frontend-backend-cn.md)。

### A.1 `elastic_task_profiles`（当前画像）

```sql
CREATE TABLE IF NOT EXISTS elastic_task_profiles (
    job_uid VARCHAR(512) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    cluster VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    namespace VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    profile_version VARCHAR(32) NOT NULL,
    rule_version VARCHAR(64) NOT NULL,
    generated_at BIGINT NOT NULL,
    state VARCHAR(16) NOT NULL,               -- ready | stale | insufficient
    identity JSON NOT NULL,                   -- 身份域
    training_context JSON NOT NULL,           -- 训练域
    resource_shape JSON NOT NULL,             -- 资源域
    elasticity_config JSON NOT NULL,          -- 弹性配置域
    benefit_stats JSON NOT NULL,              -- 收益域
    execution_quality JSON NOT NULL,          -- 执行质量域
    evidence_quality JSON NOT NULL,           -- 证据质量域
    reuse_stats JSON NOT NULL,                -- 复用域
    baseline_id VARCHAR(64) NULL,
    missing_data JSON NOT NULL,
    KEY ix_profile_cluster (cluster(191), namespace(191)),
    KEY ix_profile_rule (rule_version, generated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

### A.2 `elastic_task_profile_history`（画像版本历史）

```sql
CREATE TABLE IF NOT EXISTS elastic_task_profile_history (
    id VARCHAR(64) NOT NULL PRIMARY KEY,       -- uuid
    job_uid VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    profile_version VARCHAR(32) NOT NULL,
    rule_version VARCHAR(64) NOT NULL,
    generated_at BIGINT NOT NULL,
    reason VARCHAR(64) NOT NULL,               -- event | terminal | scheduled | manual_rebuild
    profile JSON NOT NULL,                     -- 与当前表同构的完整快照
    KEY ix_profile_history_job (job_uid, generated_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

### A.3 `elastic_task_baselines`（任务级冻结基线）

```sql
CREATE TABLE IF NOT EXISTS elastic_task_baselines (
    baseline_id VARCHAR(64) NOT NULL PRIMARY KEY,
    job_uid VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    cluster VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    rule_version VARCHAR(64) NOT NULL,
    source_event_id VARCHAR(512) NULL,
    source_type VARCHAR(32) NOT NULL,          -- estimate | control_run | manual
    baseline_seconds DOUBLE NOT NULL,
    frozen_at BIGINT NOT NULL,
    remaining_work DOUBLE NULL,
    q0 DOUBLE NULL,
    target_work DOUBLE NULL,
    comparable_config_hash VARCHAR(128) NULL,
    control_job_uid VARCHAR(512) NULL,
    payload JSON NOT NULL,
    UNIQUE KEY uq_job_rule (job_uid, rule_version),
    KEY ix_baseline_job (job_uid, frozen_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

与现有表的关系：

- `elastic_task_profiles.job_uid` → `jobs.uid`（1:1）。
- `elastic_task_baselines.source_event_id` → `elastic_events.event_id`（可空）。
- `reuse_stats.reuse_key` 与 Brain `elastic_exploration_history.reuse_key` 同算法，跨表检索需同时带 `cluster`。
- `cluster_baselines` 是资源池周期快照，不与任务基线合并；看板分别展示。
