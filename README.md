# redis-mq-lab

基于 Redis 数据结构实现的消息队列实验项目，用 Spring Boot 暴露 HTTP 接口，演示生产、消费、确认、超时重投和死信处理。

> 本项目用于学习与实验，不是生产级消息队列实现。已知的可靠性、并发和性能问题见 [docs/mq-design-review.md](docs/mq-design-review.md)。

## 相关文档

- [Redis 实现消息队列 - List 篇](docs/Redis实现消息队列-List篇.md)：项目的实现过程与设计取舍
- [设计问题记录](docs/mq-design-review.md)：当前实现的可靠性、并发和性能问题

## 功能

- **生产 / 消费**：生产者 `LPUSH` 写入队列，消费者 `RPOP` 取出，FIFO 消费。
- **备份哈希**：消息取出后写入 `backup` 哈希，确认或转死信后删除。
- **超时重投**：消息领取时间写入 `processing` ZSET；定时任务扫描超时未确认的消息，重新投递。
- **确认回滚**：`ack` 删除备份和 processing 记录，未全部成功时按原状态回滚。
- **死信处理**：超过最大重投次数的消息进入死信 ZSET，保留消息内容；定时任务清理过期死信。
- **HTTP 接口**：统一的 `ApiResponse` 响应结构。

## 技术栈

- Java 21
- Spring Boot 4.1.3（`spring-boot-starter-webmvc`、`spring-boot-starter-data-redis`、`spring-boot-starter-validation`）
- Maven Wrapper 3.10.2
- Lombok、Spring DevTools、GraalVM Native Build Tools

## 队列结构

每个队列（`{queue}` 为队列名）使用以下 key：

| Key | 类型 | 说明 |
| --- | --- | --- |
| `redis:mq:{queue}` | List | 待消费消息，生产者 `LPUSH`，消费者 `RPOP` |
| `redis:mq:{queue}:backup` | Hash | 消息 id → 消息实体，取出后备份 |
| `redis:mq:{queue}:processing` | ZSet | 消息 id，score 为领取时间戳 |
| `redis:mq:{queue}:dead` | ZSet | 死信消息实体，score 为进入死信的时间 |

Value 使用 Jackson JSON 序列化，通过 `@class` 记录具体类型，便于在 `redis-cli` 中查看和还原。

## 后台任务

| 任务 | 间隔 | 行为 |
| --- | --- | --- |
| `ProcessingScannerTask` | 5 秒 | 扫描 `redis:mq:*:processing`，超过 3 秒未确认的消息重新投递；重试达到 3 次后转入死信 |
| `DeadLetterCleanupTask` | 10 秒 | 扫描 `redis:mq:*:dead`，删除进入死信超过 24 小时的消息 |

超时、重试次数、扫描间隔和死信保留期目前都是代码中的常量。

## 快速开始

### 前置条件

- JDK 21
- 本机 Redis（默认 `localhost:6379`，无密码）

### 启动

```bash
./mvnw spring-boot:run
```

应用默认监听 `8080` 端口。

### HTTP 接口

生产消息：

```bash
curl -X POST http://localhost:8080/mq/producer/orders \
  -H "Content-Type: application/json" \
  -d '{"message":"hello"}'
```

响应 `data` 为入队后的队列长度。

消费消息：

```bash
curl -X POST http://localhost:8080/mq/consumer/orders
```

响应 `data` 为消息实体（包含 `id`、`message`、`resurrect`）；队列为空时为 `null`。

确认消息（`messageId` 取自消费响应中的 `id`）：

```bash
curl -X POST http://localhost:8080/mq/ack/orders/<messageId>
```

响应 `data` 表示确认是否成功。

> 消费后必须在 3 秒内 ack，否则消息会被扫描任务重新投递；累计重试 3 次后进入死信。

### 配置

Redis 连接配置位于 `src/main/resources/application.yaml`：

```yaml
spring:
  data:
    redis:
      host: localhost
      port: 6379
      password:
```

## 项目结构

```text
src/main/java/io/github/pymili/redismqlab
├── common/          # 统一响应、Redis key 定义
├── config/          # RedisTemplate 与序列化配置
├── controller/mq/   # HTTP 接口
├── dto/mq/          # 请求体
├── entity/mq/       # 存入 Redis 的消息实体
├── service/mq/
│   ├── RedisMessageQueue.java
│   └── impl/
│       ├── BackupHashOperations.java
│       ├── ProcessingZSetOperations.java
│       └── list/RedisListMessageQueueImpl.java
└── task/mq/         # processing 扫描与死信清理任务

docs/
├── Redis实现消息队列-List篇.md  # 实现过程文章
├── mq-design-review.md          # 设计问题记录
└── images/                      # 文章配图
```

## 测试

```bash
./mvnw test
```

当前测试只有 Spring 上下文加载（`contextLoads`）。

## 已知限制

多步 Redis 操作不是原子的，没有消费者租约，多实例下定时任务没有选主；详细的现状问题与崩溃窗口见 [docs/mq-design-review.md](docs/mq-design-review.md)。

## 许可证

本项目使用 [MIT License](LICENSE)。
