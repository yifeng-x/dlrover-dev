# 弹性看板后端接口测试指南


使用 Postman 时请参阅 [Postman 测试指南及导入文件](postman/README.md)。
适用于独立部署的 Elastic Board FastAPI 后端和 MySQL 8。本文覆盖 [路由注册表](../elastic_board/api/routers/__init__.py) 中的 15 个路径、17 个 HTTP 操作。按顺序执行可检查 Master 上报、任务分析、集群统计、基线保存和异步同步。

**仅在隔离测试环境执行完整流程。** 脚本会写入任务、事件和基线，并触发同步。总览和预览也可能将平台时间写回已匹配的作业。服务没有测试数据删除接口，建议使用可销毁的专用空库。

## 1. 测试环境

### 1.1 启动后端

在 `elastic-board/backend` 目录执行。需要 Python 3.10+、MySQL 8 和 Bash。准备空库后，使用有建表权限的测试账号执行 [schema.sql](../elastic_board/storage/sql/schema.sql)。按实际环境替换下列连接参数，运行账号需要 SELECT、INSERT、UPDATE 权限。

```bash
python -m pip install -r requirements.txt
export DLROVER_MYSQL_HOST=127.0.0.1 DLROVER_MYSQL_PORT=3306
export DLROVER_MYSQL_DATABASE=board_test DLROVER_MYSQL_USER=board_test
mysql -h "$DLROVER_MYSQL_HOST" -P "$DLROVER_MYSQL_PORT" -u "$DLROVER_MYSQL_USER" -p \
  "$DLROVER_MYSQL_DATABASE" < elastic_board/storage/sql/schema.sql
read -rsp 'MySQL password: ' DLROVER_MYSQL_PASSWORD
export DLROVER_MYSQL_PASSWORD
```

在同一终端配置内置低开平台模拟接口和 GPU 模拟数据。`board-demo` 用于基线和同步，`board-master` 用于上报。保持 `DLROVER_CLUSTER` 为空以避免 Kubernetes 本地对账。回调地址必须从后端进程可达。

```bash
export DLROVER_FILTER_OPTIONS_FILE="$(mktemp)"
printf 'board-demo: [pool-a]\nboard-master: [pool-b]\n' > "$DLROVER_FILTER_OPTIONS_FILE"
export DLROVER_CLUSTER='' DLROVER_LOW_CODE_MOCK=true
export DLROVER_LOW_CODE_MOCK_URL=http://127.0.0.1:18081
export DLROVER_LOW_CODE_MOCK_BASELINE_START='2025-01-01 10:00:00'
export DLROVER_LOW_CODE_MOCK_POOL=pool-a
unset DLROVER_PROMETHEUS_URL DLROVER_GPU_UTILIZATION_URL
python main.py --host 127.0.0.1 --port 18081
```

### 1.2 已部署的 Kubernetes 测试环境

若测试 Pod 已按上述配置启动，可跳过本地启动，使用 `kubectl -n elastic-board port-forward service/elastic-board-api 18081:8080`。按实际命名空间和端口调整。Pod 中的模拟回调应指向容器内监听地址，例如 `http://127.0.0.1:8080`。筛选文件通过 ConfigMap 挂载。同步状态仅保存在进程内，测试期间固定到同一 Pod、单 worker。

优先直连后端。前端 Nginx 对上报 POST 有方法限制，探针也不走其 `/api/` 代理。走网关时按平台要求提供认证信息。应用默认关闭公开文档路由。

## 2. 执行方式与接口索引

另开终端进入 `elastic-board/backend`，准备 Bash、curl 和 jq。可在同一 Bash 会话依次执行第 3 至 7 节的代码块，也可用下面的命令提取全部 `sh` 测试块，检查生成的脚本后运行。脚本遇到非预期 HTTP 状态或断言失败会退出。

```bash
test_script=$(mktemp)
awk '/^```sh$/{emit=1; next} /^```$/{emit=0} emit' docs/api-test.md > "$test_script"
bash "$test_script"
```

下表中短路径使用前缀 `/api/v1/elastic`，探针及低开模拟接口使用表中完整路径。

| 编号 | 方法和路径 | 主要验收点 |
|---|---|---|
| 01 | GET /healthz | 进程存活 |
| 02 | GET /readyz | 数据表可读 |
| 03 | GET /filter-options | 返回集群和资源池 |
| 04 | POST /job-snapshots | 生命周期写入、过期上报 |
| 05 | POST /events | 事件写入、重复及冲突 |
| 06 | GET /jobs | 过滤结果包含已上报作业 |
| 07 | GET /jobs/{uid}/dashboard | 作业身份、JCT、事件聚合 |
| 08 | GET /jct-statistics | 提交时间范围、样本数和分位数 |
| 09 | GET /api/metrics-manage/v1/finished-task-list | 模拟完成任务 |
| 10 | GET /api/metrics-manage/v1/queue-info-metrics | 模拟排队统计 |
| 11 | GET /mock/gpu-utilization | 模拟 GPU 序列 |
| 12 | GET /overview | 按完成时间聚合任务、GPU 和排队指标 |
| 13 | POST /baselines/preview | 计算快照，不保存基线 |
| 14 | POST /baselines | 校验预览 ID，幂等保存 |
| 15 | GET /baselines | 按集群、资源池和类型回查 |
| 16 | POST /task-sync | 发起同步、复用缓存 |
| 17 | GET /task-sync | 查询同一范围的进程内状态 |

## 3. 请求约定与探针（01–03）

时间戳使用 Unix 秒。POST 发送 JSON，带 Content-Length，正文大小为 1 字节至 1 MiB，读取超时 5 秒。下面的 `check_http` 默认 GET，提供第三个参数时使用 POST。预期状态码匹配后将 JSON 写到标准输出，便于继续断言。不要将 Bash 的只读变量 `UID` 用作作业标识。

```sh
set -euo pipefail
BASE=http://127.0.0.1:18081
API=$BASE/api/v1/elastic
PLATFORM=$BASE/api/metrics-manage/v1
RUN=$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')
JOB=board-$RUN
echo "测试作业 $JOB" >&2

check_http() {
  local expected=$1 url=$2 result code
  shift 2
  local -a args=()
  if (( $# )); then args=(-H 'Content-Type: application/json' --data-binary "$1"); fi
  result=$(curl -sS --max-time 30 -w '\n%{http_code}' "${args[@]}" "$url") || return 1
  code=${result##*$'\n'}
  echo "$code $url" >&2
  if [[ "$code" != "$expected" ]]; then echo "$result" >&2; return 1; fi
  printf '%s\n' "${result%$'\n'*}"
}

check_http 200 "$BASE/healthz" | jq -e '.status == "alive"'
check_http 200 "$BASE/readyz" | jq -e '.status == "ready"'
check_http 200 "$API/filter-options" | jq -e '
  any(.items[]; .cluster=="board-demo" and (.resource_pools | index("pool-a") != null))'
```

`healthz` 不访问数据库。若仅 `readyz` 失败，检查 MySQL 连接、读权限和表结构。筛选文件缺失时接口正常返回 `{"items":[]}`，错误格式则返回 503。

## 4. Master 上报与任务分析（04–08）

先注册一项已完成的弹性任务，再上报一个带计划 ID 的评估事件。`status` 支持 `running`、`completed`、`failed`、`cancelled`、`unknown`。`lifecycle_observed_at` 必填。`completed_at` 仅用于已完成任务，不能早于提交时间。作业 UID 和事件 ID 应为无首尾空格的非空字符串，最长 512 个字符。

```sh
SNAP=$(jq -nc --arg uid "$JOB" '{
  job_uid:$uid, job_name:"test-train", cluster:"board-master", namespace:$uid,
  job_type:"ElasticJob", resource_pool:"pool-b", elasticity_enabled:true,
  status:"completed", submitted_at:1735696800, completed_at:1735700400,
  lifecycle_observed_at:1735700410}')
check_http 200 "$API/job-snapshots" "$SNAP" | jq -e '.recorded and .inserted'
OLD=$(jq -c '.status="running" | del(.completed_at) | .lifecycle_observed_at=1735696900' <<<"$SNAP")
check_http 200 "$API/job-snapshots" "$OLD" | jq -e '.recorded and .inserted==false'

EVENT=$(jq -nc --argjson job "$SNAP" '{
  schema_version:1, event_id:("evt-"+$job.job_uid), event_type:"evaluated",
  occurred_at:1735697400, plan_id:"plan-1",
  job:($job | {job_uid,job_name,cluster,namespace})}')
check_http 200 "$API/events" "$EVENT" | jq -e '.recorded and .inserted'
check_http 200 "$API/events" "$EVENT" | jq -e '.recorded and .inserted==false'
check_http 422 "$API/events" "$(jq -c '.occurred_at+=1' <<<"$EVENT")" |
  jq -e '.code=="INVALID_RECORD"'

check_http 200 "$API/jobs?cluster=board-master&resource_pool=pool-b&job_type=ElasticJob" |
  jq -e --arg uid "$JOB" 'any(.items[]; .uid==$uid and .status=="completed")'
check_http 200 "$API/jobs/$JOB/dashboard" | jq -e --arg uid "$JOB" '
  .schema_version==1 and .job.uid==$uid and .jct.actual_seconds==3600
  and (.events|length)==1 and .events[0].plan_id=="plan-1"'
check_http 200 "$API/jct-statistics?cluster=board-master&namespace=$JOB&submitted_from=1735696800&submitted_to=1735700400&elasticity_enabled=true" |
  jq -e '.total_jobs==1 and .measured_jobs==1 and .mean_seconds==3600 and .p95_seconds==3600'
```

首次成功写入返回 `{"recorded":true,"inserted":true}`。同一事件原样重发返回 `inserted=false`，同一 ID 的不同内容返回 422。事件支持扩展字段，`gpu_sample` 由存储层拒绝。详情里的事件按计划聚合，不能用原始上报条数推断计划数。UID 含特殊字符时先 URL 编码。

任务列表三个筛选项均可省略，`resource_pool=default` 表示不限制资源池。JCT 使用提交时间左闭右开区间，两端需同时传入或同时省略。`elasticity_enabled` 可省略或传小写 `true`、`false`。示例用本轮唯一命名空间排除历史任务。

## 5. 集群总览与基线（09–15）

模拟平台按上海时区的自然日查询，起止日期均包含。总览按完成时间筛选，区间为上海时间 2025-01-01 10:00 至 12:00，左闭右开。两项模拟普通任务分别耗时 3600 秒和 4800 秒，平均值应为 4200 秒。排队汇总 `waitMinutes` 的单位是分钟，`queue_p50_seconds` 的单位是秒。

```sh
DATES='clusterName=board-demo&startDate=2025-01-01&endDate=2025-01-01'
check_http 200 "$PLATFORM/finished-task-list?$DATES" |
  jq -e '.returnCode=="SUC0000" and (.body|length)==2'
check_http 200 "$PLATFORM/queue-info-metrics?$DATES" |
  jq -e '.body[0].queueTaskCount==1 and .body[0].commonQueueTotalDuration==5'

SCOPE='cluster=board-demo&resource_pool=pool-a'
PERIOD="$SCOPE&start=1735696800&end=1735704000"
check_http 200 "$API/mock/gpu-utilization?$PERIOD" |
  jq -e '.gpu_source=="mock" and (.gpu_series|length)==24 and .gpu_coverage==100'
check_http 200 "$API/overview?$PERIOD" | jq -e '
  (.jobs|length)==2 and .metrics.measured_jobs==2 and .metrics.mean_seconds==4200
  and .metrics.p95_seconds==4800 and .metrics.queue.waitMinutes==5
  and .metrics.queue_p50_seconds==150 and .metrics.gpu_source=="mock"'
```

未配置 `DLROVER_LOW_CODE_MOCK_BASELINE_START` 时两个低开模拟接口返回 404。`DLROVER_LOW_CODE_MOCK` 控制后端是否访问模拟地址。模拟 GPU 接口独立于该开关。`gpu_source=mock` 只用于联调，不能作为实际集群收益依据。

### 预览、冲突、保存与回查

`kind=disabled` 要求周期内无弹性调整记录且相关任务关闭弹性。`kind=enabled` 要求提供非空 `strategy`，且至少有一个任务明确开启弹性。两种类型均需 `confirmed=true`、有效名称、已结束的周期和完成样本。本例使用非弹性基线。

```sh
FORM=$(jq -nc --arg name "baseline-$RUN" '{
  name:$name,cluster:"board-demo",resource_pool:"pool-a",kind:"disabled",
  start:1735696800,end:1735704000,confirmed:true}')
PREVIEW=$(check_http 200 "$API/baselines/preview" "$FORM")
jq -e '.metrics.mean_seconds==4200 and (.id|length)==64 and .cutoff>=.end' <<<"$PREVIEW"
ID=$(jq -r '.id' <<<"$PREVIEW")
LIST="$API/baselines?$SCOPE&kind=disabled"
check_http 200 "$LIST" | jq -e --arg id "$ID" 'all(.items[]; .id!=$id)'

SAVE=$(jq -c --argjson p "$PREVIEW" '.+{preview_id:$p.id,preview_cutoff:$p.cutoff}' <<<"$FORM")
check_http 409 "$API/baselines" "$(jq -c '.name+="changed"' <<<"$SAVE")" |
  jq -e '.message=="数据已变化，请重新计算后保存"'
for attempt in 1 2; do
  check_http 200 "$API/baselines" "$SAVE" | jq -e --argjson p "$PREVIEW" '.==$p'
done
check_http 200 "$LIST" | jq -e --arg id "$ID" '[.items[]|select(.id==$id)]|length==1'
```

保存时原样提交表单，并回传预览返回的 `id` 和 `cutoff`，分别映射到 `preview_id` 和 `preview_cutoff`。服务端重新计算快照。409 时需重新预览并确认。成功响应是快照本身，列表响应才有 `items`。

## 6. 异步任务同步（16–17）

`history_day` 是从 Unix 纪元起的 UTC 天数，可传整数或整数字符串，省略表示不指定历史日。POST 与轮询 GET 要使用相同的集群、资源池和历史日。`force` 必须是 JSON 布尔值。202 仅表示已开始或正在同步，最终以 GET 返回的 `state` 为准。

```sh
DAY=$((1735696800 / 86400))
SYNC=$(jq -nc --argjson day "$DAY" '{
  cluster:"board-demo",resource_pool:"pool-a",history_day:$day,force:true}')
check_http 202 "$API/task-sync" "$SYNC" | jq -e '.state=="running"'
for attempt in {1..30}; do
  STATUS=$(check_http 200 "$API/task-sync?$SCOPE&history_day=$DAY")
  STATE=$(jq -r '.state' <<<"$STATUS")
  if [[ "$STATE" != running ]]; then break; fi
  sleep 1
done
jq -e '.state=="done" and (.last_success_at|type)=="number"' <<<"$STATUS"
check_http 200 "$API/task-sync" "$(jq -c '.force=false' <<<"$SYNC")" |
  jq -e '.state=="done" and .cached==true'
```

新范围初始状态为 `idle`。同步失败时状态为 `failed`，上一次成功时间可能为空。成功后 300 秒内相同范围且 `force=false` 时复用缓存。若反复得到 `idle`，先检查范围参数、Pod 重启记录与流量路由。

## 7. 异常与边界回归

```sh
check_http 404 "$API/jobs/missing-$RUN/dashboard" | jq -e '.code=="JOB_NOT_FOUND"'
check_http 422 "$API/jobs?cluster=a&cluster=b" | jq -e '.code=="INVALID_FILTER"'
check_http 422 "$API/jct-statistics?submitted_from=1" | jq -e '.code=="INVALID_FILTER"'
check_http 422 "$API/overview?$SCOPE&start=10&end=10" | jq -e '.code=="INVALID_FILTER"'
check_http 422 "$API/events" '{"schema_version":1}' | jq -e '.code=="INVALID_RECORD"'
check_http 422 "$API/job-snapshots" '{"job_uid":"x"}' | jq -e '.code=="INVALID_RECORD"'
check_http 422 "$API/task-sync" '{"force":1}' | jq -e '.code=="INVALID_FILTER"'
check_http 422 "$API/baselines/preview" "$(jq -c '.confirmed=false' <<<"$FORM")" |
  jq -e '.code=="INVALID_BASELINE" and (.message|length)>0'
check_http 413 "$API/events" '' | jq -e '.code=="INVALID_BODY_SIZE"'
check_http 404 "$API/unknown" | jq -e '.code=="NOT_FOUND"'
echo "PASS $JOB"
```

### 可选故障注入

以下场景不包含在顺序脚本中。仅在可恢复的独立实例上模拟，完成后恢复依赖并重测探针。

| 条件 | HTTP | 预期响应或错误码 |
|---|---|---|
| MySQL 不可达，访问 `/readyz` | 503 | `{"status":"not_ready"}`，`/healthz` 仍为 200 |
| MySQL 不可达，查询任务或写入事件 | 503 | GET 为 `DATA_UNAVAILABLE`，上报为 `STORE_UNAVAILABLE` |
| 基线预览或保存时存储不可用 | 503 | `BASELINE_STORAGE_UNAVAILABLE` |
| 基线预览时低开完成任务服务或 GPU 服务不可用 | 503 | `LOW_CODE_TASKS_UNAVAILABLE` 或 `GPU_UTILIZATION_UNAVAILABLE` |
| 筛选配置不是有效的集群到资源池列表映射 | 503 | `FILTER_OPTIONS_UNAVAILABLE` |
| POST 使用 Transfer-Encoding 分块传输 | 400 | `CONTENT_LENGTH_REQUIRED` |
| POST 正文超出 1 MiB | 413 | `INVALID_BODY_SIZE` |
| POST 正文读取超过 5 秒 | 408 | `INVALID_RECORD` |

## 8. 验收与清理

- 顺序脚本最后输出 `PASS board-…`，同时记录测试版本、环境、运行标识、异常请求及实际返回值。任一断言失败时，以最后打印的状态码和 URL 定位问题。`curl -i` 可检查 `Cache-Control: no-store` 和 `X-Content-Type-Options: nosniff`。
- 再运行一次会生成新 UID、命名空间和基线名称。幂等测试在同一轮中复用相同请求。停止本地服务或端口转发，清理临时筛选文件和提取的脚本，按测试环境管理流程回收专用库。不要对共享库执行清库操作。
- 进一步回归可参考 [HTTP 测试](../tests/test_fastapi.py)、[MySQL 测试](../tests/test_elastic_mysql.py)、[基线测试](../tests/test_cluster_baselines.py) 和 [同步测试](../tests/test_task_sync.py)。在单独的测试终端安装 pytest，配置专用 MySQL 测试账号后运行 `DLROVER_TEST_MYSQL=1 python -m pytest -q`。该套件需要临时库的建库及删库权限，详见 [后端 README](../README.md)。
