# 弹性看板后端接口测试 · Postman

本指南配套 Elastic Board 独立 FastAPI 后端。集合覆盖 15 个路径、17 个 HTTP 操作，包含 34 条请求。同步轮询可能多次发送同一请求。

**完整运行会写入 MySQL。** 使用独立测试库和模拟数据。只检查连通性时，单独发送 01 和 02 即可。总览和预览也可能将平台时间写回已匹配的作业。

## 1. 准备环境和导入

1. 按[后端测试指南第 1 节](../api-test.md#1-测试环境)初始化 MySQL 8 测试库，启动本地服务或转发测试 Pod 的端口。使用 Postman 时无需执行该文档中的 curl 脚本。
2. 在 Postman 中选择 **Import**，同时导入 [Collection](elastic-board.postman_collection.json) 和 [Environment](elastic-board.postman_environment.json)。
3. 选中环境 **Elastic Board 本地测试**。在环境变量中核对下表，保存后打开集合 **弹性看板后端接口测试**。
4. 展开 **A 探针与配置**，打开 **01 进程存活**，点击 **Send**。检查 HTTP 200、响应 `{"status":"alive"}` 和 **Test Results**。再发送 02，应得到 `{"status":"ready"}`。
5. 完整测试时选择集合的 **Run**，顺序保留 A–F，迭代次数设为 1，使用默认脚本设置。检查失败断言数为 0。预期的 404、409、413、422 也有断言，不能只按 HTTP 状态码判断整组结果。

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `baseUrl` | `http://127.0.0.1:18081` | 从 Postman 访问的后端根地址，末尾不加斜杠或 API 前缀 |
| `cluster`、`pool` | `board-demo`、`pool-a` | 模拟数据、总览、基线及同步 |
| `masterCluster`、`masterPool` | `board-master`、`pool-b` | Master 上报及任务分析，和基线数据隔离 |

环境文件只控制请求参数。服务端需另外设置 `DLROVER_LOW_CODE_MOCK=true`、`DLROVER_LOW_CODE_MOCK_POOL=pool-a`、`DLROVER_LOW_CODE_MOCK_BASELINE_START=2025-01-01 10:00:00` 及可从后端访问的回调地址。关闭真实 Prometheus 和 GPU 数据源，保持 `DLROVER_CLUSTER` 为空，并在筛选配置中加入上述两个集群及对应资源池。真实平台的指标数值会与本文断言不同。

Kubernetes 可执行 `kubectl -n elastic-board port-forward service/elastic-board-api 18081:8080`。保持转发终端开启。Pod 内回调使用容器监听地址，例如 `http://127.0.0.1:8080`。测试期间使用单进程并固定到同一 Pod。应用直连无需额外认证。经过网关时在集合的 **Authorization** 中配置平台要求的认证，避免在导出文件中保存凭证。前端 Nginx 会限制上报 POST，请直连后端。

## 2. 请求清单与预期结果

以下业务路径以 `{{baseUrl}}/api/v1/elastic` 为前缀。探针和低开模拟路径从 `{{baseUrl}}` 开始。GET 参数已填入 **Params**，POST 在 **Body → raw → JSON** 中配置。使用数字秒级时间戳、JSON 布尔值，正文不超过 1 MiB。无需手动指定 Content-Length。

| 组 / 编号 | 方法和路径 | 检查项 |
|---|---|---|
| A 01 | GET /healthz | 200，进程 alive |
| A 02 | GET /readyz | 200，数据库 ready。503 时检查表结构和读权限 |
| A 03 | GET /filter-options | items 中存在指定集群及资源池 |
| B 04、04a | POST /job-snapshots | 完成快照写入成功，较早的 running 快照被忽略 |
| B 05、05a、05b | POST /events | 首次 inserted=true，原样重发为 false，同 ID 改内容返回 422 |
| B 06 | GET /jobs | 按 cluster、resource_pool、job_type 查询，本轮作业为 completed |
| B 07 | GET /jobs/{uid}/dashboard | 返回同一 UID，JCT 为 3600 秒，只有一个聚合计划 |
| B 08 | GET /jct-statistics | 按本轮 namespace、提交时间和弹性开关过滤，样本数 1，P95 为 3600 秒 |
| C 09 | GET /api/metrics-manage/v1/finished-task-list | 模拟平台返回两项任务 |
| C 10 | GET /api/metrics-manage/v1/queue-info-metrics | 1 项排队任务，普通作业总排队时间 5 分钟 |
| C 11 | GET /mock/gpu-utilization | 来源 mock，24 个采样点，覆盖率 100% |
| C 12 | GET /overview | 2 个有效样本，平均 4200 秒，P95 为 4800 秒 |
| D 13 | POST /baselines/preview | 返回 id、cutoff 和 metrics，生成预览 |
| D 13a、15 | GET /baselines | 保存前无本轮 ID，重复保存后同一 ID 只有一条 |
| D 14a、14、14b | POST /baselines | 修改名称返回 409，正常保存和重复保存均返回 200 |
| E 16、17a | POST /task-sync | 强制同步返回 202，完成后 300 秒内再次提交返回 200 且 cached=true |
| E 17 | GET /task-sync | 轮询直到 done，last_success_at 为数字 |

## 3. 单独调试与变量传递

### B 组 · 上报和查询

从 04 开始。每次发送 04，前置脚本都会生成新的集合变量 `jobUid`。05 使用它构造事件 ID，06–08 使用它定位相同作业。调试重复上报时，在 05 之后发送 05a，期间不要重新发送 04。若只查看已有作业，可手动设置集合变量 `jobUid` 后发送 07，示例的固定 JCT 和计划断言仅适用于样例任务。

05 的请求体如下。事件时间应位于任务运行期，示例中的集群和命名空间与 04 保持一致。

```json
{
  "schema_version": 1,
  "event_id": "evt-{{jobUid}}",
  "event_type": "evaluated",
  "occurred_at": 1735697400,
  "plan_id": "plan-1",
  "job": {
    "job_uid": "{{jobUid}}",
    "job_name": "test-train",
    "cluster": "{{masterCluster}}",
    "namespace": "{{jobUid}}"
  }
}
```

首次写入应返回 `{"recorded":true,"inserted":true}`。重复写入仍为 200，`inserted` 变为 false。

### C、D 组 · 周期统计与基线

09、10 使用上海自然日 2025-01-01。11–15 使用上海时间 10:00 至 12:00，对应 `[1735696800, 1735704000)`。JCT 统计按提交时间过滤，集群总览按完成时间过滤。

手动按 **13 → 13a → 14a → 14 → 14b → 15** 发送。13 生成 `baselineName`，响应脚本将 `id` 和 `cutoff` 写入集合变量 `previewId` 和 `previewCutoff`。14 的 Body 如下，时间变量保留数字类型。

```text
{
  "name": "{{baselineName}}",
  "cluster": "{{cluster}}",
  "resource_pool": "{{pool}}",
  "kind": "disabled",
  "start": 1735696800,
  "end": 1735704000,
  "confirmed": true,
  "preview_id": "{{previewId}}",
  "preview_cutoff": {{previewCutoff}}
}
```

14a 故意修改名称。正常保存遇到 409 时，重新发送 13 并核对结果，再发送 14。若改测 enabled 基线，需提供非空 strategy，并准备至少一项明确启用弹性的任务。默认模拟样本是普通任务。

### E 组 · 异步同步

先发送 16，随后发送 17。Runner 在 running 状态下每隔约 1 秒重试，最多查询 30 次。手动 Send 时需自行重复发送 17。看到 done 后再发 17a。POST 与 GET 的 cluster、resource_pool 和 history_day 必须相同，history_day 是 Unix 纪元以来的 UTC 天数。idle 表示没有当前范围的同步记录，failed 时检查平台连接和后端日志。

动态变量均保存在集合中，不要在环境里再创建同名变量。如果单独点击 Send 调试，请在同一会话从所在组的第一条请求开始。

## 4. F 组异常测试与排错

| 编号 | 输入 | 预期 |
|---|---|---|
| F1 | 不存在的作业 | 404 JOB_NOT_FOUND |
| F2–F4 | 重复筛选项、缺失时间上界、起止相等 | 422 INVALID_FILTER |
| F5–F6 | 事件缺字段、快照缺观测时间 | 422 INVALID_RECORD |
| F7 | force 使用数字 1 | 422 INVALID_FILTER |
| F8 | confirmed 为 false | 422 INVALID_BASELINE |
| F9 | 未注册路径 | 404 NOT_FOUND |
| F10 | 空 POST 正文 | 413 INVALID_BODY_SIZE |

若收到 HTML、403 或网关 404，先核对 baseUrl 和代理规则。若 03 返回空列表，检查配置文件挂载。若只有 09、10 返回 404，检查模拟基线开始时间。若保存请求中仍有未替换的变量，检查 13 的响应和集合变量，确认预览成功。

## 5. 命令行复测与收尾

已安装 Newman 时，在本目录执行同一集合。添加 `-n 2` 可连续运行两轮，验证变量更新和数据隔离。

```bash
newman run elastic-board.postman_collection.json -e elastic-board.postman_environment.json
```

记录环境、版本、jobUid、previewId 和失败断言。每次完整运行都会新增样例数据。测试结束后关闭端口转发或临时服务，按测试库管理流程清理专用库。服务未提供删除测试数据的 API。
