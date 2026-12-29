# Elastic Board 前端

本目录可以单独发布。生产镜像使用 Nginx 提供静态资源并将浏览器的同源 /api/ 请求转给远端后端。无需 Python、数据库凭证或后端源码。

## 前端代码组织

入口为 `src/main.tsx`。页面功能按业务分组，测试与对应实现放在同一目录。

| 目录 | 职责 |
| --- | --- |
| `app/` | 看板布局、侧栏、跨页面跳转、任务选择状态和全局样式 |
| `features/cluster/` | 集群总览、基线创建与比较、GPU 趋势 |
| `features/task/` | 单任务收益、训练趋势、弹性事件表格与详情、任务同步 |
| `api/` | 统一请求前缀和错误处理，按任务、集群、基线、同步和筛选拆分接口 |
| `schemas/` | Zod 响应校验和推导出的 TypeScript 类型 |
| `domain/` | JCT 与事件收益计算 |
| `shared/` | 共用组件和筛选配置 Hook |
| `mocks/` | 跨页面使用的演示任务和事件 |

`api/http.ts` 中的 `API_PREFIX` 默认为 `/api/v1/elastic`。业务接口传入相对路径和对应的 Zod 模型。Hook 负责轮询、取消请求和页面状态。切换后端地址时配置 Nginx 或 Vite 代理即可。

新增功能优先放在对应的 features 子目录。集群与任务页面通过 App 回调联动，避免互相导入页面组件。集群专用基线样例位于 `features/cluster/demo.ts`。修改演示数据或接口契约后，在两个终端分别运行 `node scripts/showcase-mock.mjs` 和 `node scripts/check-showcase.mjs` 检查样例。

## Kubernetes 独立部署

在当前目录执行。以下示例使用已有命名空间。将上下文、命名空间、仓库和版本替换为实际值，并将 deploy/deployment.yaml 的 image 设置为同一镜像地址。私有仓库需在目标平台配置拉取凭证。

```bash
CTX=target-web
NS=elastic-board
IMAGE=registry.example.com/elastic-board-web:0.1.0
docker build -t "$IMAGE" .
docker push "$IMAGE"
```

在 deploy/configmap.yaml 配置 DASHBOARD_BACKEND。默认 http://elastic-board-api:8080 适合同命名空间。若后端位于同一集群的 training 命名空间，可用 http://elastic-board-api.training.svc:8080。跨集群使用后端内网网关，例如 https://board-api.example.com。确保 Pod 能解析域名、访问目标并信任其证书。前端无需数据库 Secret。

提交前检查目标环境。Kubernetes 使用 deploy/ 下的配置，不加载 Compose 的 .env。

```bash
kubectl --context "$CTX" -n "$NS" apply --dry-run=server -f deploy/
kubectl --context "$CTX" -n "$NS" apply -f deploy/
kubectl --context "$CTX" -n "$NS" rollout status deployment/elastic-board-web
kubectl --context "$CTX" -n "$NS" port-forward service/elastic-board-web 18081:8080
```

保持端口转发，在另一终端执行 `curl -f http://127.0.0.1:18081/api/v1/elastic/filter-options`。修改配置并重新 apply 后执行 `kubectl --context "$CTX" -n "$NS" rollout restart deployment/elastic-board-web`。

默认仅集群内部可访问。使用平台网关时将流量转至 elastic-board-web 的 8080 端口。若使用 Ingress，请替换 examples/ingress.yaml 的 ingressClassName、域名和 TLS Secret，提前准备证书。前端网关需要接入平台用户认证。模板本身不提供鉴权。确认访问策略生效后执行 `kubectl --context "$CTX" -n "$NS" apply -f examples/ingress.yaml`。

## Docker Compose

在前端主机执行 `cp .env.example .env`，填写 DASHBOARD_BACKEND，例如 `https://board-api.example.com`。必须是 Nginx 容器可解析和访问的源地址，包含协议和可选端口，不带路径或尾部斜杠。不要使用 localhost 指向其他容器或主机。HTTPS 需要容器信任后端证书。

```bash
docker compose up -d --build
curl -f http://127.0.0.1:8081/index.html
curl -f http://127.0.0.1:8081/api/v1/elastic/filter-options
```

第一条检查静态资源，第二条检查后端连通性。WEB_BIND 默认为 127.0.0.1:8081，可在宿主机通过带用户认证的网关发布。修改 .env 后运行 `docker compose up -d` 重建容器，无需重新打包前端。后端地址必须能在 Nginx 启动时解析，建议使用稳定的网关域名。

## 单独构建镜像

```bash
docker build -t elastic-board-web:local .
docker run --rm -p 127.0.0.1:8081:8080 \
  -e DASHBOARD_BACKEND=https://board-api.example.com elastic-board-web:local
```

容器监听 8080。Master 直接向后端网关上报。前端只为任务同步、基线预览和保存放行 POST。

## 静态部署与开发

Node.js 22+ 下执行 `npm ci && npm run build`，发布 dist/。自有静态服务器需要配置 /api/ 反代，可参考 nginx.conf.template。DASHBOARD_BACKEND 在容器启动时由 Nginx 模板读取，浏览器不会读取它。

开发时运行 `DLROVER_ELASTIC_API_URL=https://board-api.example.com npm run dev`。使用 /?mode=demo 预览。运行 `npm test` 执行前端测试。可选的跨语言契约测试使用已安装 elastic-board wheel 的 Python 环境，激活后执行 `BOARD_CONTRACT_TEST=1 npm test`。
