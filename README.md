# etcd NOSPACE 一键恢复控制台

三成员 etcd 集群 + Flask 网页的 NOSPACE 告警演练与恢复工具。值班员在网页上
点击一次即可完成「压缩历史修订 → 逐成员碎片整理 → 校验库大小 → 解除告警 →
探针写入读回」的完整恢复流程；成员失联或库大小未达标时**保留告警并指出卡住的
成员**，处理后可直接重试。

## 恢复流程（`app/recovery.py`）

1. 读取当前 NOSPACE 告警，并逐成员直连测量整理前的真实 `dbSize`；
2. 取集群最新 revision，调用 KV Compaction 丢弃历史修订（**不删除任何现存键**）；
3. 对每个**可达**成员逐个调用 Maintenance Defragment，重写 boltdb 回收空闲页；
4. 再次逐成员测量：失联或 `dbSize >= 配额` 的成员记为「卡住成员」，
   **不解除告警**，页面点名展示，可重试；
5. 全部成员低于配额后，逐成员精确解除 NOSPACE 告警（见下方「网关注意事项」）；
6. 写入一个带 UUID 的探针键并**读回比对一致**，才判定恢复成功；
7. 对比恢复前后的键数量，确认现有键值全部保留（仅多出探针键）。

所有步骤幂等，重试安全：重复压缩会被识别为「已压缩」并跳过，碎片整理可重复执行。

## 方式一：Docker Compose（推荐，需要本机有 Docker）

```bash
docker compose up -d --build              # 起 3 成员 etcd + Flask 网页
docker compose run --rm seeder           # 内置样例：真实打满 8MiB 配额触发 NOSPACE
# 浏览器打开 http://localhost:5000 ，点击「启动恢复 / 重试」
docker compose stop etcd-2               # 演练成员失联（恢复会被阻断并点名 etcd-2）
docker compose start etcd-2              # 成员恢复后网页上重试即可
docker compose down -v                   # 停止并清理数据卷
```

成员端口：etcd-1 `2379`、etcd-2 `2381`、etcd-3 `2383`；网页 `5000`。
配额通过 `--quota-backend-bytes=8388608`（8 MiB）故意调小，样例约 30 轮
256 KiB 写入即可触发真实告警。

## 方式二：无 Docker 的本地进程模式

环境无 Docker 时，`scripts/` 用下载好的 etcd 二进制以本地进程跑等价三成员集群
（端口、配额与 compose 完全一致）：

```bash
scripts/local_start_cluster.sh           # 启动 node1/node2/node3
.venv/bin/python -I scripts/seed_nospace.py   # 触发真实 NOSPACE
scripts/run_web.sh                        # 启动 Flask（http://localhost:5000）
scripts/local_stop_member.sh node2        # 模拟单成员失联
scripts/local_start_member.sh node2       # 单成员归队
scripts/local_stop_cluster.sh             # 停止集群
scripts/local_clean.sh                    # 清理本地数据与日志
```

Python 依赖（Flask、requests）装在项目内 `.venv`，不污染系统环境。

## 网页与接口

| 路径 | 说明 |
| --- | --- |
| `GET /` | 仪表盘：健康状态、NOSPACE 告警、逐成员实测库大小与配额占比、恢复步骤流（3s 自动刷新） |
| `GET /api/state` | 上述数据的 JSON |
| `POST /api/recover` | 启动/重试恢复（后台线程执行，互斥锁防止并发任务） |

## 网关注意事项（实测结论）

etcd 自带的 gRPC JSON 网关（`/v3/...`）对 Alarm DEACTIVATE 的处理与 gRPC 客户端
不同：服务端只删除「请求 memberID 精确命中」的告警，`memberID=0 表示全集群` 是
etcdctl 在客户端逐个成员展开实现的；经 JSON 网关发送 `memberID=0` 不会清掉成员级
NOSPACE（实测 etcd 3.5.21）。因此本工具的 `alarm_disarm()` 先列出告警成员，再对
每个具体 memberID 发送 DEACTIVATE，行为与 `etcdctl alarm disarm` 等价。

## 目录结构

```
app/etcd_client.py    etcd v3 JSON 网关客户端（状态/告警/压缩/碎片整理/KV）
app/recovery.py       恢复状态机与步骤日志
app/web.py            Flask 路由与聚合状态
app/templates/        仪表盘页面
scripts/              本地集群管理与 NOSPACE 样例
web/Dockerfile        Flask/seeder 镜像
docker-compose.yml    三成员集群 + 网页 + 样例服务
```

## 限制与余项

- 网页无鉴权，定位为内网值班演练工具，未做登录/权限控制；
- 碎片整理期间该成员会短暂阻塞请求，生产环境建议串行、低峰执行（本工具已串行）；
- 本地模式的 etcd 二进制位于 `tools/etcd/`（由华为云镜像下载，未纳入 git）；
- 未实现告警/操作审计持久化，恢复步骤日志仅保存在进程内存中。
