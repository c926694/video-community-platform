# simple_bilibili 后端架构与目录排布规范

[系统设计目录](modules/README.md) · [视频详情动静分离](modules/video-detail-design.md)

## 1. 进程形态与模块化架构

后端使用单一 Go 模块（`backend/go.mod`），由 API 和 Worker 两个进程提供在线服务和异步任务。

- **Server（`cmd/server`）** 提供 Gin HTTP REST 接口与 WebSocket 长连接。
- **Worker（`cmd/worker`）** 运行 RocketMQ 消费者，执行 FFmpeg 转码、统一点赞聚合落库、互动统计与热榜更新、行为画像更新、站内消息生成和动态分发。FFmpeg 转码通过并发信号量与 `-threads` 参数限制 CPU 占用。

核心业务代码按领域纵向划分为 11 个高内聚模块（4 层严格单向 DAG），存放在 `backend/internal/modules/` 下。每个模块内部平铺 `routes.go`、`handler.go`、`service.go`、`repository.go`（纯 MySQL 接口与实现）、`model.go`、`dto.go`；存在专属复杂 Redis 数据结构（如热榜 ZSet、布隆位图、签到 Bitmap、播放缓冲 Hash、未读计数 Hash、用户画像 ZSet 等）时单独拆分角色命名的 Redis Store 文件（如 `hot_rank_store.go`、`bloom_store.go`、`checkin_store.go`），有异步消费或定时计算任务的模块在同目录内放置 `consumer.go` 或 `jobs.go`。

### 1.1 模块内部分层与跨模块协作约束

```mermaid
flowchart LR
    Client["前端 Web 客户端"]
    MW["transport/http/middleware (TraceID / 鉴权 / 限流 / 日志 / 指标)"]
    WS["transport/websocket (WebSocket 连接与房间中心)"]

    subgraph Module["业务模块：internal/modules/<domain>"]
        Routes["routes.go (路由组自注册)"]
        Handler["handler (入口唯一参数校验)"]
        Service["service (主业务流程 / 事务 / 缓存编排 / 内存拼装)"]
        Repo["repository.go (本模块 MySQL 单表仓储接口与实现)"]
        RStore["*_store.go (可选：模块专属复杂 Redis 结构存储)"]
        Consumer["consumer.go / jobs.go (异步消费与定时计算)"]
    end

    Bootstrap["internal/bootstrap (provider / server / worker / consumers / shutdown)"]
    LowerSvc["允许调用的下层模块 Service"]
    Infra["internal/infra (mysql / redis / mq / minio / outbox / ffmpeg / logger / metrics)"]

    Client --> MW
    Client --> WS
    MW --> Routes
    Routes --> Handler
    Handler --> Service
    WS --> Service
    Consumer --> Service
    Service --> Repo
    Service --> RStore
    Service --> LowerSvc
    Service --> Infra
    Repo --> Infra
    RStore --> Infra
    Consumer --> Infra
    Bootstrap -. "注入依赖与下层模块 Service" .-> Service
```

- **模块内单向依赖**：`handler` 只调用本模块 `service` 并仅接触请求/响应 `dto`；`service` 负责业务编排、事务协调、缓存读写失效、跨表内存组装与 `model -> dto` 转换；`repository.go` 顶部统一声明 `Repository` 接口并仅负责本模块 MySQL 数据存取，禁止反向依赖 `service` 或混入 Redis/错误码映射。
- **禁止跨模块直接访问其他模块的仓储与 Redis 键**：每张表与每组 Redis Key 前缀仅归属一个模块。
- **跨模块单向调用**：明确规定每个模块允许直接调用的下层模块 `Service`，绝不出现两个模块互相调用。按数据归属划分接口（如查看某 UP 主投稿视频归属 `video`，查看收藏夹归属 `interaction`，查看关注与粉丝归属 `social`，全站统一计数归属 `like`），保持 `user` 与 `like` 模块不依赖上层业务模块。
- **反向联动通过 RocketMQ 异步消费与窄回调解耦**：评论更新视频计数、视频发布触发动态与推荐入池、点赞异步聚合与站内通知等通过 RocketMQ 事件异步消费及 `bootstrap/provider.go` 注入的窄回调完成，避免循环依赖。

## 2. 完整目录排布规范

### 2.1 仓库顶层结构

| 路径 | 职责说明 |
| :--- | :--- |
| `.gitignore` | Git 忽略规则（忽略 `AGENTS.md`、本地密钥配置、构建产物与依赖目录） |
| `docs/` | 业务需求文档与前后端架构文档 |
| `frontend/` | React + TypeScript + Vite 前端工程 |
| `backend/` | Go 后端服务工程 |
| `deployments/` | Docker Compose 编排、Dockerfile、Nginx、RocketMQ、Canal、Prometheus 与 Grafana 配置 |

### 2.2 `backend/` 顶层结构

| 路径 | 职责说明 |
| :--- | :--- |
| `backend/go.mod` | Go 模块依赖定义（`module simple_bilibili/backend`） |
| `backend/cmd/server/main.go` | 在线 HTTP / WebSocket 服务入口，仅调用 `internal/bootstrap.RunServer` |
| `backend/cmd/worker/main.go` | 后台异步消费与定时任务进程入口，仅调用 `internal/bootstrap.RunWorker` |
| `backend/configs/config.example.yaml` | 完整配置项模板与字段说明 |
| `backend/configs/config.yaml` | 本地运行配置文件（已被 `.gitignore` 忽略） |
| `backend/migrations/` | 按四位序号递增的 MySQL 迁移脚本（`0001_xxx.up.sql`、`0001_xxx.down.sql`） |
| `backend/scripts/` | 种子数据初始化脚本与本地联调辅助脚本 |
| `backend/internal/` | 全部核心业务模块与内部基础设施实现（严禁包含任何 `*_test.go`） |
| `backend/tests/` | 独立测试目录：`testutil/`（共享 `httptest` 环境与统一 HTTP 客户端）、`modules/<domain>/`（按业务域拆分的端到端 HTTP/WS 黑盒测试）、`infra/`（配置/存储/MQ/传输中间件黑盒测试）、`pkg/`（纯算法与基础包公开 API 测试） |

### 2.3 `backend/internal/` 子目录排布

| 目录路径 | 职责说明 |
| :--- | :--- |
| `internal/config/` | 配置结构体定义，使用 Viper 读取 YAML 配置文件并支持环境变量覆盖与启动校验 |
| `internal/bootstrap/` | 进程装配层（`provider.go`、`server.go`、`worker.go`、`consumers.go`、`shutdown.go`），按单向依赖顺序初始化基础设施、各模块仓储/服务/处理器、路由挂载与消费者启停 |
| `internal/transport/` | 传输协议通用能力：`http/response.go`（5 位分段业务错误码、`BizError` 与统一 JSON 响应函数）、`http/middleware/`（TraceID、结构化日志、异常恢复、JWT 鉴权、Redis 滑动窗口限流、Prometheus 指标）、`websocket/`（`handler.go`、`connection.go`、`hub.go`） |
| `internal/infra/` | 第三方中间件与外部工具客户端封装（`mysql` 含启动自动迁移、`redis` 含连接池/通用 JSON 缓存/限流/分布式锁、`mq` 含 RocketMQ 生产消费封装与全部业务 Topic/事件结构、`minio`、`outbox`、`ffmpeg`、`logger`、`metrics`、`sensitive`） |
| `internal/pkg/` | 无外部 I/O 状态的通用基础包（`jwt`、`password`、`snowflake`、`pagination`、`tx`、`hotrank`、`media`、`search`） |
| `internal/modules/` | 11 个按 4 层严格单向 DAG 划分的独立业务模块 |

## 3. 十一个业务模块排布清单（4 层严格 DAG）

- **Layer 0（基础底座）**：`user`、`upload`、`like`
- **Layer 1（核心内容）**：`video` → (`user`, `upload`, `like`)
- **Layer 2（互动与关系）**：`danmaku` → (`video`)；`comment` / `interaction` / `social` → (`user`, `video`, `like`)
- **Layer 3（聚合消费与触达）**：`message` → (`user`, `social`)；`notification` → (`user`, `video`, `comment`)；`recommend` → (`video`, `interaction`)

| 层级 | 模块目录 | 负责业务范围 | 独占数据表 | 允许直接调用的模块 | 模块内标准文件 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| L0 | `internal/modules/user/` | 注册登录、双 Token 续期与注销、个人资料与头像、用户基础信息批量查询、代币余额乐观锁扣减、每日惰性签到 Bitmap | `user`、`user_checkin` | 无 | `routes.go`、`handler.go`、`service.go`、`repository.go`、`session_store.go`、`checkin_store.go`、`checkin.go`、`model.go`、`dto.go` |
| L0 | `internal/modules/upload/` | 图片预签名直传、文件哈希秒传、MinIO 分片预签名直传、断点续传与分片合并、已完成上传任务校验与过期清理 | `upload_task` | 无 | `routes.go`、`handler.go`、`service.go`、`repository.go`、`consumer.go`、`model.go`、`dto.go` |
| L0 | `internal/modules/like/` | 全站统一点赞中心（视频/评论/动态），实时点赞计数缓存、关系校验、滑动窗口聚合刷盘与下游联动（无独立 HTTP 路由，由宿主业务域委托调用） | `like_record`、`like_stat`、`like_stat_event` | 无（通过窄回调通知下游） | `service.go`、`repository.go`、`like_store.go`、`consumer.go`、`model.go`、`dto.go` |
| L1 | `internal/modules/video/` | 稿件发布与编辑、分 P 关联上传任务、消费 FFmpeg 多清晰度 HLS 转码任务、分区/标签/首页轮播图、视频详情缓存与布隆防穿透、衰减热榜与统计同步、预约发布、推荐召回只读查询、`LIKE` 基础搜索 | `category`、`home_banner`、`video`、`video_part`、`video_stat`、`video_stat_event`、`tag`、`video_tag` | `user`、`upload`、`like`（窄接口） | `routes.go`、`handler.go`、`service.go`、`repository.go`、`bloom_store.go`、`hot_rank_store.go`、`recommend_access.go`、`consumer.go`、`jobs.go`、`model.go`、`dto.go` |
| L2 | `internal/modules/danmaku/` | 历史弹幕按时间分段缓存拉取、发送弹幕用户级限流、弹幕拉模式批量持久化、热点弹幕计数与 WebSocket 房间广播 | `danmaku` | `video` | `routes.go`、`handler.go`、`service.go`、`repository.go`、`hot_store.go`、`consumer.go`、`model.go`、`dto.go` |
| L2 | `internal/modules/comment/` | 两级楼中楼发表与回复、最热/最新游标分页、点赞接入统一点赞中心、UP 主置顶与点赞标记 | `comment` | `user`、`video`、`like` | `routes.go`、`handler.go`、`service.go`、`repository.go`、`consumer.go`、`model.go`、`dto.go` |
| L2 | `internal/modules/interaction/` | 点赞转发、投币事务、一键三连编排、多收藏夹管理、播放量缓冲与观看历史批量回写、近期观看记录查询 | `video_interaction`、`coin_ledger`、`interaction_stat_outbox`、`favorite_folder`、`favorite_item`、`watch_history` | `user`、`video`、`like` | `routes.go`、`handler.go`、`service.go`、`repository.go`、`play_buffer.go`、`history_store.go`、`consumer.go`、`model.go`、`dto.go` |
| L2 | `internal/modules/social/` | 关注与互关判定、粉丝列表、视频与图文动态、混合模式动态流（普通写扩散/大 V 读扩散）、动态点赞（接入 `like.BizDynamic`） | `user_follow`、`dynamic_post`、`dynamic_inbox`、`social_video_publication` | `user`、`video`、`like` | `routes.go`、`handler.go`、`service.go`、`repository.go`、`follow.go`、`dynamics.go`、`consumer.go`、`model.go`、`dto.go` |
| L3 | `internal/modules/message/` | 互关一对一文字私信会话、消息幂等发送、历史分页、已读水位线与 `/ws/private-messages` 实时推送 | `private_conversation`、`private_message` | `user`、`social`（互关窄接口） | `routes.go`、`handler.go`、`service.go`、`repository.go`、`model.go`、`dto.go` |
| L3 | `internal/modules/notification/` | 全站站内通知消费落库、四类未读计数 Hash 缓存、已读标记与通知卡片聚合查询 | `notification` | `user`、`video`、`comment` | `routes.go`、`handler.go`、`service.go`、`repository.go`、`unread_store.go`、`consumer.go`、`model.go`、`dto.go` |
| L3 | `internal/modules/recommend/` | 行为画像更新、首页多路召回与曝光去重、相关推荐、全站与分区排行榜 | `user_video_behavior` | `video`、`interaction`（观看历史窄接口） | `routes.go`、`handler.go`、`service.go`、`repository.go`、`profile_store.go`、`rankings.go`、`recall.go`、`consumer.go`、`model.go`、`dto.go` |

## 4. 各层编码与工程规范

### 4.1 入口校验与内部类型约定
- 所有外部传入数据（Query、Path、JSON Body、Header）只在对应模块的 `handler` 层校验一次；校验通过后将确定类型的值传入 `service` 层，内部函数不再重复执行防御性空值或格式校验。

### 4.2 Service 层主流程与跨表组装规范
- 每个 `service` 公开方法只写清晰的主业务流程，将具体处理步骤放入同文件下方的私有辅助函数，并在主业务方法调用每个私有函数前附上中文注释说明该步骤的业务意图。
- 关联数据组装严格在 `service` 层分步执行：先调用本模块 `store` 获取实体列表，再提取关联 ID 列表调用下层模块 `Service` 的批量查询方法，最后通过 `map[int64]T` 在内存中拼装响应结构体。
- 热点读取方法在 `service` 层统一接入 `singleflight` 合并回源查询，视频详情等接口先经过布隆过滤器校验，缓存过期时间附加随机抖动区间。

### 4.3 Repository 与 Redis Store 职责边界规范
- 所有 SQL 语句必须显式声明列名，严禁出现 `SELECT *`，严禁出现 `JOIN` 连表查询与物理外键约束。
- 批量查询统一使用 `sqlx.In` 并调用 `db.Rebind(query)`；调用方传入空 ID 切片时，方法入口直接返回空切片与 `nil`。
- 所有写事务通过 `internal/pkg/tx.WithTx` 执行，将事务句柄注入 `context.Context`；模块 `repository.go` 自动识别事务上下文或普通连接池。
- 同事务跨模块强一致场景（如投币同时扣减用户代币余额与写入互动记录），由发起模块开启 `tx.WithTx` 并将带事务的 `context.Context` 传入下层模块 `Service` 方法。
- 普通 KV/JSON 缓存由模块 `service` 直接调用 `internal/infra/redis`（`Get`、`Set`、`MGet`、`Delete`）；专属复杂 Redis 数据结构独立为模块内角色命名的 `*_store.go`，禁止跨模块读写其他模块的 Redis 键。

### 4.4 统一 HTTP 响应格式与错误码分段规范
- **HTTP 状态码约定**：除 WebSocket 连接握手与协议升级、`/metrics` 等协议必需场景外，全部 HTTP 业务接口（包含请求成功、参数错误、鉴权失败、路由不存在、业务失败与服务内部错误）统一返回 HTTP 状态码 `200`。
- **响应体结构约定**：所有 HTTP 接口返回 JSON 固定包含三个字段：`code`、`data`、`msg`（`{"code": 0, "data": ..., "msg": "ok"}`）。前端仅依据 `code` 判断请求成功、参数错误、业务错误或服务端内部错误。
- **错误传递原则**：任意层级发生错误立即携带必要上下文向上返回，在 `handler` 或全局异常恢复中间件中通过 `internal/transport/http/response.go` 映射为对应业务错误码、记录 `BizCodeKey` 并统一输出 HTTP `200` 响应。
- `internal/transport/http/response.go` 按模块划分 5 位错误码区间：
  - `0`：请求成功
  - `10000 - 10999`：通用系统与协议错误（如 `10001` 参数错误、`10002` 未登录或凭证无效、`10003` 无操作权限、`10004` 资源或接口不存在、`10005` 请求过于频繁、`10500` 服务内部错误）
  - `11000 - 11999`：`user` 模块
  - `20000 - 20999`：`upload` 与 `video` 模块
  - `30000 - 30999`：`danmaku` 与 `comment` 模块
  - `40000 - 40999`：`interaction` 模块（点赞、投币、收藏、观看历史）
  - `50000 - 50999`：`social` 模块（关注、动态、通知）
  - `60000 - 60999`：`recommend` 模块（推荐流、排行榜与搜索）

### 4.5 注释与测试规范
- 代码标识符保持英文原名，注释使用中文，为结构体、字段、公开方法、路由与关键私有逻辑提供清晰业务意图说明。
- 全部测试统一收敛在 `backend/tests/` 独立目录（`tests/testutil/`、`tests/modules/<domain>/`、`tests/infra/`、`tests/pkg/`），`backend/internal/` 下严禁存放任何 `*_test.go` 文件。
- 业务模块测试坚持黑盒视角（`package <domain>_test`）：通过真实 `httptest.Server` 路由、完整中间件链与真实容器（MySQL / Redis / MinIO / RocketMQ）端到端验证 HTTP/WebSocket 契约与统一 `{code, data, msg}` 响应；不为测试暴露模块私有函数或跳过 `handler -> service -> repository` 分层，不针对内部私有逻辑编写白盒单测。
- 无独立 HTTP 路由的内部能力底座（如 `like` 模块）通过其宿主业务域（`interaction`、`comment`、`social`）的端到端 HTTP 测试一并验证。

## 5. 核心跨进程数据链路

### 5.1 视频上传直传与异步转码链路

```mermaid
flowchart LR
    Web["前端客户端"]
    UploadH["modules/upload (handler)"]
    UploadS["modules/upload (service)"]
    VideoH["modules/video (handler)"]
    VideoS["modules/video (service)"]
    MinIO["MinIO 对象存储"]
    MQ["RocketMQ (video_transcode_topic)"]
    VideoC["modules/video (consumer)"]
    FFmpeg["infra/ffmpeg"]
    MySQL["MySQL (upload_task / video / video_part)"]

    Web -- "1. 初始化任务与获取预签名 URL" --> UploadH
    UploadH --> UploadS
    UploadS --> MySQL
    UploadS -- "签发预签名 URL" --> MinIO
    Web -- "2. 分片直传" --> MinIO
    Web -- "3. 请求合并分片" --> UploadH
    UploadS -- "合并对象并标记上传完成" --> MinIO
    Web -- "4. 提交稿件与分 P 列表" --> VideoH
    VideoH --> VideoS
    VideoS -- "校验已完成上传任务" --> UploadS
    VideoS --> MySQL
    VideoS -- "5. 按分 P 投递转码任务" --> MQ
    MQ --> VideoC
    VideoC -- "6. 拉取原始文件并转码 HLS" --> FFmpeg
    FFmpeg -- "7. 上传封面与 .m3u8/.ts" --> MinIO
    VideoC -- "8. 更新清晰度地址与发布状态" --> MySQL
```

### 5.2 推荐系统实时采集与在线召回链路

```mermaid
flowchart LR
    Web["前端客户端"]
    RecH["modules/recommend (handler)"]
    RecS["modules/recommend (service)"]
    MQ["RocketMQ (user_behavior_topic)"]
    RecC["modules/recommend (consumer)"]
    StatsMQ["RocketMQ (video_stat_sync_topic)"]
    Stats["modules/video (统计消费者)"]
    Redis["Redis (兴趣画像 / 热榜 / 负反馈集合)"]
    MySQL["MySQL (行为记录 / 视频统计 / 视频和用户资料)"]

    Web -- "上报播放/三连/不感兴趣" --> RecH
    RecH --> RecS
    RecS -- "投递行为事件" --> MQ
    MQ --> RecC
    RecC -- "持久化明细" --> MySQL
    RecC -- "ZINCRBY 更新用户画像" --> Redis
    StatsMQ --> Stats
    Stats -- "写入互动计数和排序分" --> MySQL
    Stats -- "提交后更新 Redis ZSet" --> Redis
    Web -- "请求首页推荐或相关推荐" --> RecH
    RecS -- "三路召回与去重打散" --> Redis
    RecS -- "调用 video 与 user Service 批量查询视频与 UP 主" --> MySQL
```

## 6. 数据库迁移与本地构建命令规范

### 6.1 `migrations/` 脚本与 Go 启动自动迁移规范
- 每个迁移版本成对提供 `XXXX_description.up.sql` 与 `XXXX_description.down.sql`，并通过 `migrations/embed.go`（`//go:embed *.up.sql`）打包进 Go 二进制文件。
- Go 后端服务启动连上 MySQL 后自动获取会话锁 `GET_LOCK('simple_bilibili_schema_migrate', 30)`，按版本号顺序幂等执行未应用的 `.up.sql` 脚本并写入 `schema_migrations` 表。
- 已合入主分支的迁移脚本禁止修改，后续表结构演进必须新建更高编号的迁移文件。
- 所有建表语句的每个字段都必须附带 `COMMENT` 业务字段说明，且严禁声明 `FOREIGN KEY` 物理外键约束。

### 6.2 容器启动与常用本地命令

| 命令 | 用途 |
| :--- | :--- |
| `docker compose -f deployments/docker-compose.yml up -d` | 启动 MySQL、Redis、MinIO 与 RocketMQ 容器 |
| `go run ./cmd/server -config configs/config.yaml` | 在 `backend/` 下启动在线 HTTP / WebSocket 服务 |
| `go run ./cmd/worker -config configs/config.yaml` | 在 `backend/` 下启动后台消费与定时任务进程 |
| `go build ./...` | 编译全部后端代码 |
| `go test -race -count=1 ./tests/...` | 运行独立测试目录下的全部黑盒与基础包测试（需联调容器时附加 `BILIBILI_*_INTEGRATION=1`） |
| `go vet ./...` | 执行 Go 静态检查 |
