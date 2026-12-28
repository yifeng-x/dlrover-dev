# Elastic Board

## Kubernetes 独立发布

[部署后端](backend/README.md) 和 [部署前端](frontend/README.md) 分别在各自目录操作。每个 deploy/ 只包含本服务的 Deployment、ConfigMap 和 ClusterIP Service。镜像仓库、数据源和域名使用示例值，发布前需替换。每端独立选择 kubeconfig 上下文和已有命名空间。

| 部署位置 | 前端 deploy/configmap.yaml 中的 DASHBOARD_BACKEND |
| --- | --- |
| 同一命名空间 | http://elastic-board-api:8080 |
| 同集群不同命名空间 | http://elastic-board-api.后端命名空间.svc:8080（替换命名空间） |
| 不同集群 | https://board-api.example.com（替换为后端内网网关） |

先让后端就绪，再启动前端。浏览器只访问前端，Master 向后端网关上报。两个 examples/ingress.yaml 均为可选模板，需配置平台访问控制后单独提交。默认不创建外部入口。配置通过环境变量加载，修改 ConfigMap 或 Secret 后重启对应 Deployment。

## 本地 Docker Compose

前后端使用两个独立的 Compose 项目，可分别复制到不同服务器或代码仓库。两个目录均包含 Dockerfile、配置示例、部署说明和测试。无需安装 DLRover。

| 部署单元 | 配置 | 默认宿主机入口 |
| --- | --- | --- |
| [后端](backend/README.md) | backend/.env 和 backend/filter-options.yaml | 127.0.0.1:8080 |
| [前端](frontend/README.md) | frontend/.env 中的 DASHBOARD_BACKEND | 127.0.0.1:8081 |

在各自目录复制 .env.example 为 .env，按对应说明填写配置，分别执行 `docker compose up -d --build`。更新或停止其中一个项目不会操作另一个项目。

跨主机时通过内网网关发布后端，将前端 DASHBOARD_BACKEND 指向该网关源地址。浏览器只访问前端，Master 直接向后端上报。前端不需要数据库密码。

从原联合部署迁移时，将旧 .env 中的数据源配置和 filter-options.yaml 放进 backend/，给 frontend/ 单独配置后端地址。新旧服务并行验证时使用不同的宿主机端口，切换网关后再停用原服务。
