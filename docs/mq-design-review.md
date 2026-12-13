# Redis List MQ 设计问题记录

- 记录日期：2026-12-10（2026-12-14 更新）
- 范围：`redis-mq-lab` 当前的消息队列实现
- 说明：只记录现状问题，不包含改造方案

涉及代码：

- `src/main/java/io/github/pymili/redismqlab/service/mq/impl/list/RedisListMessageQueueImpl.java`
- `src/main/java/io/github/pymili/redismqlab/service/mq/impl/ProcessingZSetOperations.java`
- `src/main/java/io/github/pymili/redismqlab/service/mq/impl/BackupHashOperations.java`
- `src/main/java/io/github/pymili/redismqlab/task/mq/ProcessingScannerTask.java`
- `src/main/java/io/github/pymili/redismqlab/task/mq/DeadLetterCleanupTask.java`
- `src/main/java/io/github/pymili/redismqlab/controller/mq/MessageQueueController.java`
- `src/main/java/io/github/pymili/redismqlab/common/RedisMqKeys.java`
- `src/main/java/io/github/pymili/redismqlab/config/RedisConfig.java`
- `src/main/java/io/github/pymili/redismqlab/entity/mq/RedisMessageQueueEntity.java`

## 相对上一版的变化

- 移除了静态内存备份 `BACK_MAP`，Redis 的 backup 哈希成为唯一备份来源。
- `consumer`、`ack`、`dead`、`resurrect` 增加了写失败检测和回滚。
- 死信从 `List<messageId>` 改为 ZSET：member 为消息实体，score 为进入死信的时间。
- 新增 `DeadLetterCleanupTask`，每 10 秒清理超过 24 小时保留期的死信。
- processing、backup 的 Redis 操作分别抽取到 `ProcessingZSetOperations`、`BackupHashOperations`。
- 补充记录 processing 的结构取舍：ZSet 支持按 score 查超时、按 id 删除；List + `LMOVE` 虽然能原子交接，但这两项操作会退化为 O(N)。
- 补充记录死信保留期结束后直接删除、没有归档或导出，人工排查窗口固定为 24 小时。

## 结论

影响最大的仍是第 1、2 节：多步操作缺少原子性，以及没有消费者租约和所有权。回滚只在能观察到写失败时生效，进程崩溃留下的中间状态仍无法自愈，消息既可能丢，也可能重复。

性能问题在实验规模下不明显，但两个定时任务的全库扫描、`resurrect` 的逐条多轮往返会随数据量放大。

## 1. 可靠性：多步操作不是原子的

- `consumer()` 依次执行 `RPOP → HSET backup → ZADD processing`，并分别用 `HEXISTS`/`ZSCORE` 校验。备份失败会 `RPUSH` 回队列，processing 失败会 `RPUSH` 回队列并删除备份。剩余崩溃窗口：`RPOP` 之后、写 backup 之前崩溃，消息丢失；写 backup 之后、写 processing 之前崩溃，消息只在 backup 中，扫描任务看不到它。
- 当前 processing 使用 ZSet 而不是 List：`score` 支持按时间区间查超时消息，`ZREM` 支持按 messageId 删除；代价就是上面这三个步骤不能合并成一次操作。List + `LMOVE` 能把取出和登记合成一条命令，但 List 没有 score，找超时消息和按 id 删除都会退化为 O(N)。
- `ack()` 先读取 backup 实体和 processing score 作为快照，再执行 `HDEL backup → ZREM processing`；没有全部删除成功时用快照回滚。剩余崩溃窗口：`HDEL` 成功、`ZREM` 之前崩溃，backup 已不存在，扫描器即使发现残留 processing，`resurrect()` 也会因备份缺失只清理 processing，消息内容无法恢复。
- `dead()` 依次执行 `HGET backup → ZADD dead → ZREM processing → HDEL backup`，失败时回滚死信、backup 和 processing。剩余崩溃窗口：`ZADD dead` 之后崩溃，消息同时留在死信和 processing 中，扫描任务会再次进入 `dead`（同一实体重复 `ZADD` 只更新 score），通常可以继续收敛；`ZREM processing` 之后、`HDEL backup` 之前崩溃，会留下没有 TTL 的 backup 孤儿。
- `resurrect()` 依次执行 `HGET backup → ZSCORE processing → ZREM processing → HSET backup → LPUSH 队列`，并读回校验重投次数。失败时会恢复 processing、回滚重投次数。剩余崩溃窗口：`ZREM processing` 之后、`HSET backup` 之前崩溃，消息只在 backup 中且 processing 已无记录，扫描任务不会再发现它；`HSET backup` 之后、`LPUSH` 之前崩溃，消息在 backup 中但不在消费队列。
- backup 缺失时，`resurrect()` 仍然只清理 processing 并返回 `false`，无法写入死信，因为消息内容已经不存在。
- 回滚本身也是多步 Redis 操作，回滚失败会留下不一致状态；所有流程都没有使用事务、Lua 或 `MULTI/EXEC`。
- 结论：当前实现比上一版更不容易在可观测的写失败中丢消息，但仍不能保证 at-least-once 或 at-most-once，进程崩溃点仍然决定消息是否丢失。

## 2. 超时、租约与并发

- 固定 3 秒超时，没有心跳或续租。处理时间超过 3 秒的消息必然被重投，慢消费者会持续产生重复消费。
- 没有消费者身份或投递凭证。`ack` 只按 `messageId`，超时重投后旧消费者仍能 ack，把新消费者正在处理的消息确认掉。
- processing 的 score 使用应用侧 `System.currentTimeMillis()`；多实例时钟不一致或 NTP 跳变会直接影响超时判断。
- 同一条消息被重复领取时，`addIfAbsent` 不会更新已存在的 score，超时计时仍从第一次领取开始；后领取的消费者可能刚拿到消息就被扫描任务判定为超时。
- 多实例同时运行 `@Scheduled` 扫描，没有 leader 或分布式锁：`ProcessingScannerTask`、`DeadLetterCleanupTask` 会在每个实例上各跑一份。`resurrect` 靠 `ZREM` 结果防重，`dead` 靠备份存在性与同一实体 `ZADD` 收敛，但两个实例的回滚可能互相覆盖。
- 消费者无法主动否定消息或立即重投，只能等 3 秒超时。

## 3. 死信与数据生命周期

- 死信 ZSET 存储完整消息实体（含 id、resurrect、message），score 为进入死信的时间；比上一版只存 id 更便于排查。
- `DeadLetterCleanupTask` 每 10 秒扫描 `redis:mq:*:dead`，删除早于 24 小时保留期的死信；保留时长和扫描间隔都是硬编码，不能按队列调整。
- 仍然没有读取、重放或手动删除死信的接口。
- 保留期结束会被无条件删除，没有归档、导出或审计记录；如果 24 小时内没有人工处理，死信内容和排查线索会一起消失。
- 正常路径下 `ack()` 和 `dead()` 都会删除 backup；异常路径或进程崩溃仍可能留下 backup 孤儿，backup 没有 TTL 或清理任务。
- 重投时消息同时存在于 backup 和消费队列，两份状态靠多次写保持一致，崩溃时可能不一致。
- JSON 中写入 `@class`，类改名或换包后旧数据无法反序列化；没有 schema 版本。
- 消息本身没有过期时间或最大存活时间，只有进入死信后受保留期约束。

## 4. 队列 key 与命名

- key 前缀固定为 `redis:mq:`，没有环境或应用命名空间，多个应用共用 Redis 会冲突。
- `queue` 路径参数没有校验。拼写错误会静默创建新队列；queue 名包含 `:processing`、`:backup`、`:dead` 时，会和其他队列的派生 key 冲突。
- 死信清理使用 `redis:mq:*:dead` 模式扫描，同样依赖 queue 名中不含 `:dead` 等保留后缀。
- 同一队列的四类 key 没有 hash tag，集群下会分布在不同 slot；当前都是单 key 操作所以能运行，但多 key 原子操作无从谈起。

## 5. 接口与消费语义

- `consumer` 用 `RPOP`，空队列直接返回 `null`，客户端只能轮询；没有阻塞消费。
- 一次只能消费、确认一条消息，没有批量接口。
- `consumer` 返回 `Object`，实现里强转 `RedisMessageQueueEntity`，消息类型不安全。
- `ack`、`dead`、`resurrect` 返回 `boolean`，把“成功”“已不存在”“状态不符”混在一起；`ack` 接口一律返回 200，后台任务则直接忽略 `dead`/`resurrect` 的返回值。
- `producer` 直接把 `ProducerDTO` 存成 message，实际数据是 `{message:{message:"..."}}` 的嵌套，存储结构绑定了 HTTP DTO。
- `consumer` 把存储实体（含 `id`、`resurrect`）直接作为 API 数据返回，没有独立的响应模型。
- 多消费者并发下不保证严格顺序；重投使用 `leftPush` 重新入队，会进一步打乱原有顺序。
- 没有生产者幂等键，调用方重试会生成多条不同 id 的消息。
- 死信内容可读，但没有通过接口暴露，外部无法查询或重放。

## 6. 扫描与性能

- `ProcessingScannerTask` 每 5 秒、`DeadLetterCleanupTask` 每 10 秒对全库 SCAN 一遍，即使没有活跃队列也照跑；开销与 keyspace 大小成正比，多实例时会成倍增加。
- 两个 `@Scheduled` 任务默认共用 Spring Boot 的单线程调度池（`spring.task.scheduling.pool.size` 默认为 `1`），一个任务执行时间变长会推迟另一个任务。
- `rangeByScore` 一次取出全部超时消息，没有分页或上限，积压时一次性加载到内存。
- 死信清理使用 `removeRangeByScore` 批量删除，单次操作是高效的，但扫描仍是全库模式。
- `resurrect` 每条超时消息需要多次 Redis 往返（HGET、ZSCORE、ZREM、HSET、HGET 校验、LPUSH），没有 pipeline 或批量处理。
- `ack`、`dead` 为实现回滚增加了 HGET、ZSCORE 等额外读取，进一步增加单次确认的往返次数。
- SCAN 可能重复返回同一个 key；多实例或回滚失败时，`dead` 仍可能被重复执行（同一实体只更新 score，但回滚删除可能误删另一实例刚写入的数据）。

## 7. 可观测性、配置与测试

- service 和 task 现在有 `info`/`warn`/`debug` 日志，但扫描任务仍忽略 `resurrect`/`dead` 的返回值，回滚是否成功只能从日志观察；没有指标。
- 超时 3 秒、重试 3 次、扫描 5 秒、批次 100，以及死信保留 24 小时、清理间隔 10 秒都是硬编码，不能按队列或环境调整。
- 只有 `contextLoads` 测试，ack、重投、死信、回滚、并发场景都没有覆盖。
- 接口没有认证或授权，任何调用方都能 ack 任意 `messageId`。
