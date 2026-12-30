# 本地 HTTP 压测

从 `backend` 目录执行。Docker Compose 新建 MySQL 8.4、Redis 7.4、RocketMQ 5.3.4 和 MinIO 容器，服务端口绑定本机回环接口。程序使用空的 `simple_bilibili_load_test` 数据库与 Redis DB 11，启动同一份应用 API 与消费者，完成后删除 MinIO 测试桶。

```sh
mkdir -p ../.work/go-tmp
export GOTMPDIR="$PWD/../.work/go-tmp" TMPDIR="$PWD/../.work/go-tmp"
docker compose -f cmd/loadtest/compose.yaml up -d --wait
docker compose -f cmd/loadtest/compose.yaml exec -T broker sh /home/rocketmq/loadtest-init-topics.sh
go run ./cmd/loadtest -output "../.work/loadtest-$(date +%Y%m%d-%H%M%S).jsonl"
docker compose -f cmd/loadtest/compose.yaml down -v
```

压测失败时也执行最后一条命令，清理该 Compose 项目的数据库和数据卷。每轮使用独立且为空的数据库和 Redis DB，以及尚未创建的 MinIO 桶。传入其他配置时使用 `-config`，并为该轮单独部署集群名为 `LoadtestCluster` 的 RocketMQ。每个主题使用一个队列，程序用后发动态的收件箱记录确认大账号已跳过写扩散。

## 数据与请求

- 批量准备 6,013 个测试账号、36,011 条预置关注关系、一个已发布视频、100 条根评论及 300 条回复。200 个热点关注通过 HTTP 产生。压测请求使用应用 JWT，密码登录场景实际调用 bcrypt 并核对 Redis 刷新会话。
- 10 个普通作者各有 3,001 个粉丝，各发布 3 条带图动态。发布前通过 API 取得上传地址并向 MinIO 上传 PNG，发布阶段测量图片转正、数据库写入和事件投递入口。写扩散完成后核对每条动态的收件箱行数与 MinIO 配图。
- 信息流的 50 个读者均关注普通作者和拥有 6,000 个粉丝的大账号。通知的 50 个工作协程各完成两轮真实游标分页。点赞操作按账号顺序执行，观看进度覆盖 1,000 个不同账号，播放与登录使用不同的测试客户端地址。
- 视频详情预热缓存，累计完成 1,000 次读取后并发编辑标题。评论回复使用 30 个账号，每个账号发送 3 条，分别回复根评论和同一楼层内的子评论。

## 指标与断言

每个 HTTP 场景输出一条 `http` JSON 记录。耗时以秒记录，`avg`、`P50`、`P95`、`P99` 和 `Max` 以毫秒记录，包含 Go 客户端发送请求、读取响应和校验响应的时间。分位数取排序后向上取整的位置，QPS 为请求数除以场景总耗时。

`async` 记录从第一批请求启动到数据库或 Redis 达到目标的时间，以及最后一个 HTTP 请求结束后的等待时间。写扩散吞吐使用实际粉丝收件箱行数计算，作者自己的记录另外列出。异步查询每 50 毫秒检查一次。任何请求或一致性断言失败均返回非零退出码。

## 大规模对照压测

进入 backend 目录，使用 Python 3.12+、Go、Git 和 Docker Compose。保留本地端口 41860 至 41865 给测试容器使用。运行时会持续占用本机 CPU 和磁盘。每个场景独立创建容器，退出时清理当前测试项目的容器及数据卷。

```sh
sh cmd/loadtest/run_scale.sh
```

可指定场景，例如 `sh cmd/loadtest/run_scale.sh mixed push`。原始结果和错误日志保存在命令输出的 `.work/scale/run-*` 目录。检查每个 JSONL 最后一条记录的 `passed`。脚本以 Go build overlay 加入测试计数及直查入口，正式 API 和 Worker 不含这些入口。历史版本通过 Git archive 导出到单独目录。两组 HTTP 比较共用本机回环接口，客户端、API 和 Worker 在同一进程。常规运行命令仍为 `go run ./cmd/loadtest`，程序会同时启动 API 和 Worker。

### detail

100、500、1000、2000 个闭环 HTTP 客户端访问同一个匿名可见视频，每档运行 MySQL 直查、Redis 预热命中、每秒删除一次详情缓存三组，各 60 秒，重复三轮。每组都预读一次，计时结束后等待在途请求完成。直查组按 BV 号读取已发布稿件并调用原有详情组装逻辑。每次核对视频 ID、标题和分集。QPS 与 P99 仅统计成功响应，错误率为 fail / (ok + fail)。失败请求单独计数并导致最终测试失败。origin 记录详情回源次数，selects 为整个测试实例 Com_select 差值，包括 Worker 查询。go_busy_cores 为 Go runtime 总 CPU 时间减空闲时间后除以耗时的估算值，包含客户端，未计 Docker 服务。不能据此推断真实用户量或生产容量。

### mixed 和 push

同样的 500 名读者关注 1000、1 万、10 万、50 万、100 万粉丝作者，每档创建真实用户及关注记录。推拉结合阈值为 5000，全量写扩散对照阈值为 1000001。50 万粉丝作者按 3、3、3、1 发布 10 条文字动态，每批间隔 10 秒以遵守发布限流，其他作者各发一条。每档核对作者自身和粉丝的收件箱行数。publish_ms 为整组发布总耗时，pacing_ms 记录批次间等待，http_ms 扣除批次间等待，after_publish_ms 为最后一次请求返回到确认全部分发完成的耗时，completion_ms 从第一条请求发起计至最后一条消息分发完成。outstanding_at_publish 为发布返回时仍未完成分发的条数，含待投递和处理中事件。broker_acked_at_publish 是此时生产者已收到 Broker 确认的数量。两者是应用层采样，无法直接表示 Broker 消费位点差。随后按 100 至 500 并发每档增加 100 个客户端预热，单独记录预热结果，再用 500 并发读取动态首页 1 万次，验证最新动态、去重和当前作者的条数。不同粉丝档位的首页内容逐步增加，比较时使用同一档位。

### rank 和 historical

两组依次准备 10 万、50 万、100 万条已发布稿件，每档依次处理 100、1000、10000 条播放事件，每条对应不同视频。直接调用各自实际消费函数，每批最多 64 条，计时不含准备数据、RocketMQ 排队、定时任务等待或最终校验。当前版本在消费中更新全站和分区 ZSet，历史版本 14bb4df 在消费后立即调用一次 RefreshHotScores。consume_ms 为消费耗时，ready_ms 包含消费以及更新榜单的全部时间，未计入展示接口的缓存过期时间。mysql 为 MySQL 全局状态计数差值。校验播放量、当前版本受影响的两份 ZSet 分数及历史版本全量分数和榜单长度。评分公式不同，时间对比仅适用于给定事件数和刷新频率。
