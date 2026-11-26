# Kubernetes 备份恢复服务（控制器 / 子资源归主、幂等重试、冲突隔离）

把一份 Kubernetes 备份里的控制器（属主）和它们的子资源恢复到“新集群”。
服务用 **FastAPI** 接收同一命名空间的对象 JSON，按属主关系拓扑恢复：
先拿到属主在目标集群的**新 UID**，再创建子资源并把 `ownerReferences.uid`
改写成新 UID。

内置一个**持久化的本地模拟目标集群**：创建对象时签发新 UID，可注入
“创建已落库、回执丢失”故障。所有工单、对象状态、新 UID 和模拟目标数据都在
SQLite（Compose 中为挂载卷 `/data/restore.db`），**重启不丢、可继续恢复**。

---

## 1. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
```

打开 **http://localhost:8000/docs** ，所有接口都能在 Swagger UI 里直接
“Try it out”提交和查询。健康检查：<http://localhost:8000/healthz>。

### 本地 Python（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
# 另一个终端：
python scripts/e2e_check.py        # 真机 uvicorn + 重启 + 全链路断言
python -m pytest tests/ -q        # 36 个单元/接口测试
```

数据库路径由 `RESTORE_DB_PATH` 控制，默认 `./data/restore.db`，
Compose 固定为 `/data/restore.db`（命名卷 `restore-data`）。

---

## 2. 在 `/docs` 里三分钟验证两个重点

页面：`POST /api/restore-jobs` → Try it out，请求体下拉框自带三个示例。

### A. 丢回执 → 重试原单认回对象

1. 选择示例 **`lost-receipt-demo`**（单号 `restore-demo-0001`，其中对
   `ReplicaSet/web-7d9f6b8c5` 注入一次“丢回执”），Execute。
   - 工单状态 `incomplete`；
   - ReplicaSet = `receipt_lost`（目标其实已创建，UID 已签发但调用方没收到）；
   - Pod = `waiting_owner`（属主 UID 未确认，绝不提前创建）；
   - Deployment、ConfigMap 等独立分支 = `created`。
2. 调用 **`POST /api/restore-jobs/restore-demo-0001/retry`**。
   - ReplicaSet 变成 **`adopted`** 并补回真实新 UID，`attempts` 仍为 `1`
     （只创建过一次，重试没有重复创建）；
   - Pod 随后 `created`，其 `ownerReferences[0].uid` 等于 ReplicaSet 的新 UID。
3. `GET /api/restore-jobs/restore-demo-0001` 按单号查每个对象的状态/新 UID；
   `GET /api/target/objects?namespace=shop` 查看目标侧完整对象和改写结果。

等价 curl（仓库自带示例文件）：

```bash
curl -s -X POST localhost:8000/api/restore-jobs \
  -H 'Content-Type: application/json' \
  --data @examples/restore-request-demo.json | python -m json.tool

curl -s -X POST localhost:8000/api/restore-jobs/restore-demo-0001/retry \
  | python -m json.tool
```

### B. 同类同名“来自别处” → 冲突并跳过该对象及其后代

1. `POST /api/target/objects`，用示例 **foreign**（或
   `examples/foreign-object.json`）种入一个外来的
   `ConfigMap/shared-config`（UID `foreign-fixed-uid`）。
2. `POST /api/restore-jobs` 选择 **`collision-demo`**
   （单号 `restore-collision-0001`：`shared-config → shared-child`，
   外加独立的 `independent-config`）。
   - `shared-config` = **`conflict`**，信息含目标侧现有 UID/来源；
   - `shared-child` = **`skipped_conflict`**（后代整棵跳过，不落目标）；
   - `independent-config` = `created`，独立分支照常恢复；
   - 工单状态 `completed_with_conflicts`。

```bash
curl -s -X POST localhost:8000/api/target/objects \
  -H 'Content-Type: application/json' --data @examples/foreign-object.json
curl -s -X POST localhost:8000/api/restore-jobs \
  -H 'Content-Type: application/json' --data @examples/collision-request.json
```

### C. 恢复后 Service 仍指旧容器端口名 → 在线改配 targetPort

值班场景：恢复出来的 `Service/web` 还把 `targetPort` 指到旧名字
（`http-old`/`metrics-old`），新 Pod 的容器只暴露 `http-new`/`metrics-new`。
改配按**乐观锁 + 就绪后端逐 Pod 核对**执行，任何一项不满足都整体不落库。

1. `POST /api/restore-jobs`，提交
   `examples/service-restore-demo.json`（单号 `service-remap-demo`）：
   一个带 `spec.selector` 的 Service，两个就绪 Pod（`web-pod-a/b`，
   容器端口号各不相同），外加一个 `Pending` 的 `web-pod-starting`。
2. `GET /api/services/effective?namespace=shop&service_name=web`：
   查看当前 `resourceVersion`、就绪后端数和每个 Service 端口的逐 Pod 解析；
   旧名字在 `web-pod-b` 上找不到，会出现在 `unresolved` 里。
3. 先故意带一个错误的 `resourceVersion` 调
   **`POST /api/services/reconfigure`** → **409**，响应说明版本已过期，
   Service 配置和版本保持不变。
4. 把第 2 步查到的真实 `resourceVersion` 填入
   `examples/service-reconfigure-request.json` 后再提交：
   - 两个 Service 端口（80/TCP、8080/TCP）原子改配到新名字；
   - 响应按 **Pod × Service 端口**返回实际端口号
     （`web-pod-a=8081/9090`、`web-pod-b=18081/19090`，端口号可因 Pod 而异）；
   - `Pending` Pod 不参与核对，只在 `unresolved` 中说明；
   - 成功后 `metadata.resourceVersion` 递增，再次 GET 即可查到生效配置，
     **重启进程后同样可查**（配置持久化在同一个 SQLite 卷）。
5. 想复现“端口歧义”：再恢复一个带两个同名 `http-v2` 容器端口的就绪 Pod，
   然后请求改配到 `http-v2` → **400**，响应列出全部候选，Service 原样保留。

```bash
curl -s -X POST localhost:8000/api/restore-jobs \
  -H 'Content-Type: application/json' --data @examples/service-restore-demo.json

RV=$(curl -s "localhost:8000/api/services/effective?namespace=shop&service_name=web" \
  | python -c "import sys,json; print(json.load(sys.stdin)['resource_version'])")

python - "$RV" <<'PY'
import json, sys, urllib.request
payload = json.load(open("examples/service-reconfigure-request.json"))
payload["resource_version"] = sys.argv[1]
req = urllib.request.Request(
    "http://localhost:8000/api/services/reconfigure",
    data=json.dumps(payload).encode(),
    headers={"Content-Type": "application/json"}, method="POST")
print(urllib.request.urlopen(req).read().decode())
PY

curl -s "localhost:8000/api/services/effective?namespace=shop&service_name=web"
```

---

## 3. HTTP 接口

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /api/restore-jobs` | 提交恢复单（可自带 `job_id` 单号；同单同体重放等同重试，异重体 409） |
| `GET /api/restore-jobs` | 单号列表 + 状态计数 |
| `GET /api/restore-jobs/{job_id}` | **按单号查各对象状态、属主键、新 UID、尝试次数、说明** |
| `POST /api/restore-jobs/{job_id}/retry` | 重试/继续原单（幂等对账） |
| `POST /api/restore` | 宽松入口：单个 K8s 对象 / 对象数组 / `v1/List` / 标准信封 |
| `GET /api/target/objects?namespace=` | 查看模拟目标中的对象（含完整 manifest、新 UID、来源标记） |
| `POST /api/target/objects` | 向模拟目标种入“外来对象”，用于撞名实验 |
| `POST /api/services/reconfigure` | **Service targetPort 改配**：提交命名空间、Service 名、当前 resourceVersion 与逐端口新名字；就绪后端逐 Pod 核对通过才整体生效 |
| `GET /api/services/effective` | **查询生效配置**：当前 targetPort、resourceVersion 与每个就绪 Pod 解析出的实际容器端口号（重启后可查） |
| `GET /healthz`、`/docs`、`/redoc` | 健康检查与文档 |

提交信封：

```json
{
  "job_id": "可空，空则生成 restore-xxxxxxxxxxxx",
  "namespace": "shop",
  "auto_run": true,
  "objects": [ { "apiVersion": "...", "kind": "...", "metadata": { ... } } ],
  "faults": [ { "object_key": "ReplicaSet/web-rs", "lose_receipt_times": 1 } ]
}
```

也支持直接把 `examples/backup-list.json` 这样的 `v1/List` POST 到 `/api/restore`。

---

## 4. 实现说明

### 代码结构

```
app/
  main.py        # FastAPI 应用工厂、路由、启动时恢复 stale running 工单
  schemas.py     # Pydantic 模型 + /docs 内置示例
  service.py     # 开工单、请求哈希、视图组装
  restore.py     # 校验（多属主/环/命名空间/重名）、拓扑排序、恢复状态机
  reconfigure.py # Service targetPort 改配：选择器/就绪核对、两段式复查、命名空间锁与乐观写
  target.py      # 模拟新集群：唯一约束、新 UID、丢回执故障
  db.py          # SQLite 表与事务（jobs / objects / target_objects / fault_rules，含条件更新）
  kube.py        # manifest 清洗、来源注解、ownerReference 改写
  config.py      # 状态常量与 DB 路径
scripts/e2e_check.py   # 真 uvicorn 进程 + SIGTERM/重启 的端到端断言
tests/                 # 36 个 pytest + FastAPI TestClient 用例
examples/              # 可直接 @file 提交的 JSON（含 service-* 改配示例）
Dockerfile docker-compose.yml
```

### 校验与顺序

- 所有对象必须能归到唯一一个命名空间（信封 `namespace` 或每个对象的
  `metadata.namespace`，不一致直接 400）。
- 包内属主通过 `ownerReferences[].uid` 匹配备份里的 `metadata.uid`，
  UID 缺失/对不上时退化为 `kind/name` 匹配；**每个对象最多 1 个包内属主**，
  多个返回 400。
- DFS 三色标记做**有环检测**，有环 400 并给出环路径。
- Kahn 拓扑（以输入顺序为稳定次序）保证属主先于后代处理。

### “保留配置 + 更新 ownerReferences”

创建体是原对象的深拷贝：保留 `spec/data/labels/annotations/type/...`，
仅删除源集群下发的 `metadata.uid / resourceVersion / generation /
creationTimestamp / managedFields / selfLink / ...`，然后：

- 写入本单来源注解（幂等认回的依据）：
  - `restore.example.io/job-id = <单号>`
  - `restore.example.io/object-key = Kind/name`
  - `restore.example.io/source-uid = <备份原 UID>`
- 把指向包内属主的 `ownerReferences[].uid` 改成属主在目标的新 UID；
  `name/apiVersion/controller/blockOwnerDeletion` 保持不变。
  包外 ownerReference 原样保留。

### 丢回执后的认回（幂等核心）

模拟目标的 create 顺序是：**唯一性检查 → 签发新 UID → 写 SQLite 并提交 →
（如命中故障）抛出 `ReceiptLost`**。异常刻意不携带 UID，真实模拟“不知道
到底建成没有”。

重试原单时，对每个未确认对象先按 K8s 身份
`(kind, namespace, name)` 查目标：

| 目标中的对象 | 判定 | 处理 |
| --- | --- | --- |
| 不存在 | 未创建 | 构造 manifest 后 create |
| 存在且注解 `job-id/object-key` 与本单一致 | **本单对象** | `adopted`，认回其 UID，不重复 create |
| 存在但无本单来源 / 是别的单号 | **外来对象** | `conflict`，清空待写 UID，整棵后代 `skipped_conflict` |

本地 SQLite 也持久化每个对象的 `status/target_uid/attempts`，所以即使
服务重启，对账逻辑完全一样。目标侧同样持久化在同一个卷里。

### 状态机

对象：`pending →`（无属主或属主已确认）`created`；重试对账可把未知结果
变成 `adopted`。异常分支：`receipt_lost`、`error`（均可重试）、
`waiting_owner`（属主 UID 未确认）、`conflict`、`skipped_conflict`。

工单：`pending | running | incomplete | completed |
completed_with_conflicts`。只要还有 `receipt_lost/error/waiting_owner/
pending` 就判 `incomplete`，提示重试；全部确认后，按是否存在冲突节点判
`completed(_with_conflicts)`。

### 重启与并发

- 每次状态推进都立即提交 SQLite；`docker compose restart` / 进程被杀后，
  `GET` 单号仍可查全部状态和 UID，`retry` 继续即可。
- 启动时把遗留在 `running` 的工单当作“中断于半程”，用后台线程自动跑一轮
  幂等对账（e2e 中用“手动把单子置 running 再重启”验证了自动续跑）。
- 单工单一把进程内非阻塞锁，重复点 retry 不会并发执行，正在跑时返回 409。

### Service targetPort 改配（`app/reconfigure.py`）

适用对象：带非空 `spec.selector` 的 Service（无选择器的 Service/
ExternalName 等直接 400 拒绝）。整个流程在一把**命名空间级锁**内完成，
恢复工单不取这把锁，因此其他命名空间的恢复可以照常写入。

1. **身份与版本**：按 `(Service, namespace, name)` 取目标对象；不存在 404。
   请求里的 `resourceVersion` 必须等于当前版本，否则返回 409 并带上当前
   版本号，Service 配置与版本一律不动。
2. **后端集合**：枚举同命名空间全部 Pod，只保留
   `metadata.labels` 满足 Service 选择器且 `status.phase=Running` +
   `Ready=True` 的 Pod；一个就绪后端都没有 → 409。未就绪/不匹配的 Pod
   在 `GET /api/services/effective` 的 `unresolved` 中说明原因。
3. **逐端口逐 Pod 核对**：每个待改端口（按 Service 端口号 + 协议定位）
   必须在每个就绪 Pod 的**普通容器**（不含 init 容器）里，按“新端口名 +
   Service 端口协议”找到**唯一**容器端口；找不到报缺失、多于一个报歧义，
   400 并逐条列出 Pod 与候选，整单不落库。端口号逐 Pod 解析，允许不同。
4. **两段式复查**：第一次核对通过后、写库前，重新读取 Service 和 Pod
   集合再核对一遍——核对期间新增的匹配就绪 Pod 会被纳入；若 Service
   版本在此期间被别的写操作移动，则按版本过期 409 处理。
5. **条件写**：`Store.target_update` 在同一 SQLite 事务里比对
   `resourceVersion` 后才更新 manifest，并签发严格递增的新
   `resourceVersion`；只改被请求端口的 `targetPort`，其余配置
   （selector、端口号、协议、名字等）原样保留。
6. **响应与查询**：成功响应按 Pod × Service 端口给出
   `actual_port`/`container_name`；`GET /api/services/effective`
   直接读持久化目标，重启后仍能查到生效配置与逐 Pod 实际端口。

失败语义汇总：

| 情况 | 状态码 | Service 是否被修改 |
| --- | --- | --- |
| Service 不存在 | 404 | — |
| 无 `spec.selector` | 400 | 否 |
| `resourceVersion` 过期/期间被改 | 409 | 否（保留配置与版本） |
| 没有就绪匹配后端 | 409 | 否 |
| 请求的 Service 端口不存在 | 400 | 否 |
| 新端口名在某后端缺失/歧义、协议不匹配 | 400 | 否（问题逐条列出） |
| 同一 Service 端口在请求中重复 | 422 | 否（schema 校验） |
| 全部核对通过 | 200 | 是，版本递增 |

---

## 5. 实测结果

本环境没有 Docker daemon / docker CLI，因此 Compose 文件只做了 YAML 解析
校验，**镜像构建和 `docker compose up` 需在有 Docker 的环境执行**；应用本身
已用等价的本地 uvicorn + 同一个 SQLite 卷完整实测：

- `python -m pytest tests/ -q`：**36 passed**
  - 正常三层属主链与新 UID/ownerRef 改写；
  - 丢回执 → 重试 `adopted`、不重复创建、子资源拿到新属主 UID；
  - 同单重放幂等；外来同名冲突 + 三级子树跳过 + 独立分支成功；
  - 多属主 / 环 / 命名空间不一致 / 重名 400；异重体同单号 409；
  - 跨“进程”（新建 app/同 DB 文件）状态与 UID 存活、retry 续跑；
  - 启动自动恢复 stale `running` 单；宽松 `/api/restore` 入口；
  - Service 改配 happy path（逐 Pod 端口号不同、未就绪 Pod 排除、
    协议大小写）、版本过期 409 且配置/版本不变、无就绪后端 409、
    端口缺失与**歧义** 400（含候选与原因）、协议不匹配、无选择器 400、
    未知 Service 端口、重复改配项 422、多端口原子性；
  - **恢复与改配交错**：核对期间新增的同/跨命名空间就绪 Pod 被纳入后端；
    核对期间 Service 被并发改写 → 版本过期、改配不落库；其他命名空间恢复
    在改配进行中照常提交；改配结果跨进程重启后仍可经
    `/api/services/effective` 查询。
- `python scripts/e2e_check.py`：真实启动两次 uvicorn（中间 SIGTERM +
  改写一单为 `running` 模拟中途被杀），**全部断言 PASS**，覆盖
  `/docs` 可访问、丢回执、撞名、重启后查询/续跑/自动恢复，以及场景 D：
  Service 改配的旧名不可解析、过期版本 409、双端口原子改配、逐 Pod 实际
  端口、歧义端口 400 且配置保留、新增后端纳入、重启后生效配置与版本存活。
- 另起真实 uvicorn 手工验证：`/docs` 返回 Swagger UI（200），
  `/openapi.json` 含 `service-reconfiguration` 分组、请求示例与
  请求/响应 schema；按上文 curl 流程完整演示了“恢复 → 查版本 →
  过期版本 409 → 改配 200 → 生效查询 → 其他命名空间恢复正常”。

---

## 6. 余项与已知边界

1. **未在本沙箱实跑 Docker**：无 docker 可执行文件/守护进程；`Dockerfile`
   与 `docker-compose.yml` 按标准 python:3.11-slim + 命名卷编写并通过 YAML
   校验（镜像标签随版本更新为 `k8s-backup-restore:1.1`），首次在有 Docker
   的机器上 `--build` 即会联网装锁定版本依赖。
2. **单副本假设**：SQLite + 进程内工单锁只支持一个 uvicorn worker/副本
   （Compose 未开多副本）。水平扩展需换 Postgres/etcd 并加工单租约；
   改配的乐观条件写已经按独立事务实现，迁移后可直接复用。
3. **目标是本地模拟器**，不是真正的 Kubernetes。接真集群时新增一个
   `KubeTarget`（create/get/update，正确处理 409 与 timeout/unknown 两类
   错误）即可，编排与状态机不用改；“丢回执”对应真实的超时/连接重置后
   对账，改配对应真实的 Service update 冲突（HTTP 409，reason=Conflict）。
4. **命名空间范围**：按需求只处理同一命名空间对象；`Namespace`、CRD、
   ClusterRole 等集群级资源没有做作用域特判。
5. **配置保留策略偏宽**：当前除服务端元数据外原样保留（含 `status`、
   `spec` 中可能不可变/依赖环境的字段）。生产恢复工具通常还要处理
   `status` 子资源、不可变字段清洗、StorageClass/PV 重绑定、webhook/
   CRD/接受顺序、镜像与密钥等。
6. **Service 改配的模拟边界**：
   - 只支持简单 `matchLabels` 等值选择器，未实现 `matchExpressions`/
     集合选择器，也未实现 headless Service、`publishNotReadyAddresses`、
     EndpointSlice 拓扑/端点切片对象本身；
   - Pod 就绪以 manifest 中的 `status.phase` + `Ready` 条件为准，
     不模拟 kubelet 探针翻转；init 容器端口不参与匹配；
   - 只接受**字符串型新 targetPort 名**（数字 targetPort 不在本次需求内）；
   - 没有删除/回滚接口，改配历史只体现在 resourceVersion 与持久化
     manifest 上，需要审计可再加一张改配事件表。
7. **无鉴权/TLS**，CORS `*`，仅适合内网演示；故障注入接口也未加保护。
8. 故障规则按单号持久化计数（`lose_receipt_times`），目前只能在提交时
   声明，尚未提供运行时修改/全局 chaos 开关接口。
