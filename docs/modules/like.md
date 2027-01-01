# 统一点赞系统模块说明

## 一、设计目标与业务范围

本模块（`backend/internal/modules/like/`）参考哔哩哔哩点赞系统架构，构建全站统一的通用点赞中心，以 `(biz_type, target_id)` 维度承接全部点赞业务，新业务接入点赞**无需修改表结构**：

| `biz_type` | 业务类型 | 业务联动与接入方式 |
| --- | --- | --- |
| `1` | 视频（`video`） | 替代原 `video_interaction.liked`；支撑个人空间「我赞过的视频」分页；一键三连（`Triple`）拆为编排层，事务内完成投币与收藏、事务外调用统一点赞，允许部分成功；计数聚合后同步写入 `VideoStatSyncTopic` 更新 `video_stat.like_count` 与半衰期热榜，**不再因点赞删除视频详情主缓存** |
| `2` | 评论（`comment`） | 替代原 `comment_reaction` 中的点赞分支，**摘除 `comment` 行 `SELECT ... FOR UPDATE` 悲观行锁**；评论页批量查点赞状态走 Redis ZSet Pipeline；计数聚合后同步更新 `comment.like_count` 支撑热评排序；UP 主点赞标记 `is_up_liked` 与低频点踩保持轻量独立处理 |
| `3` | 动态（`dynamic`） | 预留业务类型，后续接入直接复用存储、缓存、聚合与 RocketMQ 消费链路 |

---

## 二、整体架构与数据流

```mermaid
flowchart TD
    FE["前端（乐观更新：点击即改状态与数字，防抖提交）"]

    subgraph API["在线服务层（internal/modules/like）"]
        ReadState["读状态 / 我赞过的视频分页"]
        ReadCount["读总点赞数（BatchCount）"]
        WriteLike["点赞 / 取消点赞（Toggle）"]
    end

    subgraph Redis["Redis（读缓存 + 写聚合缓冲）"]
        RUser["like:user:{biz}:{uid}（ZSet，最近1000条 + 双哨兵）"]
        RCount["like:count:{biz}:{target_id}（String，实时总赞数）"]
        RDelta["like:{agg:biz}:delta（Hash，计数净增量缓冲）"]
        RRec["like:{agg:biz}:records（Hash，关系变更缓冲）"]
    end

    subgraph Worker["后台 Worker（每 3 秒 + 优雅停机刷盘）"]
        Flush["Lua 原子 RENAME 摘取 pending"]
        CountMQ["RocketMQ：like_count_sync_topic（带固定 batch_id）"]
        RecMQ["RocketMQ：like_record_sync_topic（按 user_id 哈希保序）"]
        CountCons["计数消费者（like_stat_event 幂等去重 + 批量更新）"]
        RecCons["关系消费者（PullConsumer 顺序批量 INSERT IGNORE / DELETE）"]
    end

    subgraph MySQL["MySQL（只存有效点赞 + 统一计数真源）"]
        Trec["like_record（有效点赞关系表）"]
        Tstat["like_stat + like_stat_event（统一计数 + 幂等表）"]
        Tdown["下游派生统计（video_stat / 热榜 / comment.like_count）"]
    end

    FE --> ReadState & ReadCount & WriteLike

    ReadState -->|"先查 ZSet；未命中直查 MySQL 回填"| RUser
    RUser -. "冷启动/过期直查 MySQL（不加 singleflight）" .-> Trec

    ReadCount -->|"先查 String；未命中 singleflight 回源"| RCount
    RCount -. "singleflight 回源（防热点视频击穿）" .-> Tstat

    WriteLike -->|"1次 Lua 原子更新"| RUser & RCount & RDelta & RRec

    RDelta & RRec --> Flush
    Flush --> CountMQ --> CountCons --> Tstat
    CountCons -->|"按 biz_type 同步派生统计"| Tdown
    Flush --> RecMQ --> RecCons -->|"批量 INSERT IGNORE / DELETE"| Trec
```

---

## 三、数据库表结构设计

点赞域完全独立，采用 **只存有效点赞（无则插、有则删）+ 独立计数真源 + 批次幂等表** 三张表（均无物理外键、无 `JOIN`、无 `seq` 冗余字段）：

### 1. `like_record`（统一点赞关系表）
- 字段：`id`（Snowflake 主键）、`biz_type`、`target_id`、`user_id`、`created_at`（`DATETIME(3)`）
- 索引：
  - `uk_like_biz_user_target (biz_type, user_id, target_id)`：保证每用户对同一实体只保留一条有效点赞，`INSERT IGNORE` 天然幂等，`DELETE` 精准删行，批量查询点赞状态走覆盖索引免回表。
  - `idx_like_user_time (biz_type, user_id, created_at DESC, target_id DESC)`：支撑冷启动/过期回源加载最近点赞以及超 1,000 条分页降级。

### 2. `like_stat`（统一点赞计数表）
- 字段：`biz_type`、`target_id`、`like_count`、`updated_at`
- 联合主键：`PRIMARY KEY (biz_type, target_id)`
- 作为全站点赞计数的唯一真源；视频/评论等业务表中的 `like_count` 为派生排序字段，由计数消费者同步。

### 3. `like_stat_event`（聚合批次幂等记录表）
- 字段：`id`（批次内单目标唯一事件 ID）、`biz_type`、`target_id`、`applied_at`
- 主键：`PRIMARY KEY (id)`，普通索引 `idx_like_stat_event_target (biz_type, target_id)`
- 与 `like_stat` 计数更新在**同一事务**提交，确保 Worker 中断重发或 RocketMQ 重投时绝不重复累加。

---

## 四、Redis 缓存与聚合缓冲设计

| Key | 数据类型 | 结构、TTL 与容错策略 |
| --- | --- | --- |
| `like:user:{biz}:{uid}` | `ZSet` | `Member = target_id`，`Score = 点赞毫秒时间戳`（用于按最近点赞倒序分页）。上限 **1,000 条**防大 Key；TTL `24h + 0~10m` 随机抖动。内置 `score = 0` 双哨兵：`"-1"` 表示全量已加载（含空用户防穿透），`"-2"` 表示超过 1,000 条已截断。**单用户私有缓存不存在高并发击穿，未命中直接查 MySQL 回填，不加 `singleflight`** |
| `like:count:{biz}:{target_id}` | `String` | 存储目标实时总赞数，TTL `1h + 0~10m` 随机抖动。全站共享热点，回源走 **`singleflight`**（读取 `like_stat` 并叠加 Redis 缓冲及在途 `pending` 中的未刷盘增量）。写入 Lua 仅当 `EXISTS == 1` 时才 `INCRBY`，避免把冷启动未加载的热点覆盖成 `1` |
| `like:{agg:biz}:delta` / `:pending` / `:pending_batch` | `Hash` / `String` | `Field = target_id`，`Value = 窗口净增量(±)`。`HINCRBY` 累加 3 秒内的 `+1/-1`；Worker 用 Lua 原子 `RENAME` 摘取到 `:pending` 并固化 `:pending_batch` 批次 ID，确保崩溃重发时幂等事件 ID 不变 |
| `like:{agg:biz}:records` / `:pending` | `Hash` | `Field = "{uid}:{target_id}"`，`Value = "1:{unix_ms}"`（新增）或 `"0:{unix_ms}"`（取消）。窗口内同一用户反复点赞/取消原地覆盖成最终态，Worker 用 Lua 原子 `RENAME` 摘取 |

---

## 五、核心链路说明

### 1. 读链路
- **查点赞状态（`IsLiked` / `BatchIsLiked`）**：
  1. 校验 `like:user:{biz}:{uid}` 是否已加载；未加载直接查 MySQL `like_record`（`LIMIT 1001`）回填 ZSet 与哨兵（`<= 1000` 写 `"-1"`，`> 1000` 截断前 1,000 条写 `"-2"`）。
  2. Pipeline 批量执行 `ZSCORE`：有分值即已赞；无分值时若存在 `"-1"` 直接返回未赞（零 DB 查询）；若存在 `"-2"`，对未命中的 ID 查一次 MySQL 覆盖索引确认（同时叠加 `records` / `pending` 在途状态）。
- **「我赞过的视频」分页（`ListLikedTargets`）**：
  - 翻页范围在前 1,000 条以内直接走 `ZREVRANGEBYSCORE like:user:1:{uid} +inf (0 LIMIT offset count`（`(0` 自动排除 `score = 0` 的哨兵）；
  - 仅对 `"-2"` 用户翻超过 1,000 条时降级查 MySQL `idx_like_user_time`。
- **查总点赞数（`Count` / `BatchCount`）**：
  - `MGET like:count:{biz}:{id}`；仅对缺失 ID 通过 `singleflight` 回源 `like_stat` 并叠加 Redis 缓冲中的在途增量后回填。

### 2. 写链路（点赞 / 取消）
1. 前端执行**乐观更新**：点击瞬间改变按钮样式和显示数字，防抖后异步提交，不阻塞交互；未登录等鉴权失败才回滚。
2. 服务端校验业务目标有效（视频已发布 / 评论有效），确保 `like:user:{biz}:{uid}` 已加载（若为 `"-2"` 用户且 `ZSCORE` 未命中，额外查一次 MySQL 确认历史老赞是否存在）。
3. 执行单次原子 Redis Lua 脚本：
   - 核对老状态，与目标状态一致则直接返回 `delta = 0`（幂等）；
   - 点赞：`ZADD` 写入 `(now_ms, target_id)`，若超 `1001` 个成员则 `ZREMRANGEBYRANK key 1 1` 删掉最旧真实点赞并将 `"-1"` 切为 `"-2"`；
   - 取消：`ZREM` 移除 `target_id`；
   - 仅当 `EXISTS like:count == 1` 时 `INCRBY` 实时总赞数（截断下限 0）；
   - 写计数聚合缓冲 `HINCRBY like:{agg:biz}:delta <target_id> <delta>`；
   - 写关系聚合缓冲 `HSET like:{agg:biz}:records "<uid>:<target_id>" "<op>:<now_ms>"`。

### 3. 后台聚合刷盘与 RocketMQ 批量落库
- **Worker 定时摘取（每 3 秒 + 优雅停机全量刷盘）**：
  - **计数流**：Lua 原子摘取 `delta -> pending`（若 `pending` 已有上次未发完数据则先续发），跳过净增量为 `0` 的目标，按确定性事件 ID（同一 `batch_id` + `target_id`）发往 `like_count_sync_topic` 后逐项 `HDEL`。
  - **关系流**：Lua 原子摘取 `records -> pending`，按 `user_id` 哈希设置 RocketMQ `ShardingKey` 路由到固定 Queue 发往 `like_record_sync_topic`，保证同一用户的点赞与取消严格保序。
- **计数消费者（`PullConsumer`）**：
  - 批内再次按 `(biz_type, target_id)` 合并有效未处理事件，单事务写 `like_stat_event` + `INSERT INTO like_stat ... ON DUPLICATE KEY UPDATE like_count = GREATEST(like_count + ?, 0)`；
  - 同步下游：`biz_type = 1` 向 `video_stat_sync_topic` 投递聚合后的 `VideoStatDelta` 更新 `video_stat.like_count` 与热榜 ZSet（不删除视频详情主缓存）；`biz_type = 2` 批量更新 `comment.like_count`。
- **关系消费者（`PullConsumer`，失败原地重试不跳过）**：
  - 批内按消息顺序折叠同 `(biz_type, user_id, target_id)` 变更，拆分为新增集与取消集；
  - 新增批量执行 `INSERT IGNORE INTO like_record (id, biz_type, target_id, user_id, created_at) VALUES ...`；
  - 取消批量执行 `DELETE FROM like_record WHERE biz_type = ? AND (user_id, target_id) IN (...)`；
  - 仅对新增点赞异步触发点赞站内通知与推荐行为上报。

### 4. 一致性边界与兜底对账
- **验收边界**：接口返回即表示 Redis 状态、计数缓冲与关系缓冲已原子写入；3 秒内完成聚合刷盘，RocketMQ 消费者重启/重投保证 `like_stat` 与有效 `like_record` 最终一致且无重复计数。
- **兜底对账**：提供 `ReconcileCount(ctx, bizType, targetID)`，以 `SELECT COUNT(*) FROM like_record WHERE biz_type = ? AND target_id = ?` 为真源校准 `like_stat` 与 `like:count` 缓存。
