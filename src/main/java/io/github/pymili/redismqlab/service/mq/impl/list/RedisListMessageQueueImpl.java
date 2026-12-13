package io.github.pymili.redismqlab.service.mq.impl.list;

import io.github.pymili.redismqlab.common.RedisMqKeys;
import io.github.pymili.redismqlab.entity.mq.RedisMessageQueueEntity;
import io.github.pymili.redismqlab.service.mq.RedisMessageQueue;
import io.github.pymili.redismqlab.service.mq.impl.BackupHashOperations;
import io.github.pymili.redismqlab.service.mq.impl.ProcessingZSetOperations;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * 基于 Redis List 的消息队列实现。
 *
 * <p>每个队列使用以下 key（{@code queue} 为队列名），key 的拼接见 {@link RedisMqKeys}：</p>
 * <ul>
 *   <li>{@code redis:mq:{queue}}：待消费消息列表，生产者从左侧写入，消费者从右侧取出</li>
 *   <li>{@code redis:mq:{queue}:processing}：处理中的消息 id，score 为领取时间</li>
 *   <li>{@code redis:mq:{queue}:backup}：消息 id 与消息实体的映射</li>
 *   <li>{@code redis:mq:{queue}:dead}：死信消息实体集合，score 为进入死信的时间</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RedisListMessageQueueImpl implements RedisMessageQueue {

    private final RedisTemplate<String, Object> redisTemplate;
    private final ProcessingZSetOperations processingZSetOperations;
    private final BackupHashOperations backupHashOperations;

    /**
     * 生成消息 id。
     *
     * @return 随机 UUID
     */
    public String generationMessageID() {
        return UUID.randomUUID().toString();
    }

    /**
     * {@inheritDoc}
     *
     * <p>消息 id 使用 UUID，重试次数初始化为 0，通过 {@code leftPush} 写入列表头部。</p>
     */
    @Override
    public Long producer(String queue, Object message) {
        // 构建消息实体
        RedisMessageQueueEntity entity = RedisMessageQueueEntity.builder()
                .id(generationMessageID())
                .message(message)
                .resurrect(0L)
                .build();

        String queueKey = RedisMqKeys.queueKey(queue);

        // 将消息推送到 redis 的 LIST 消息队列中
        Long leftPush = redisTemplate.opsForList()
                .leftPush(queueKey, entity);
        if (leftPush == null) {
            throw new RuntimeException(
                    "Failed to add %s to %s".formatted(entity.getId(), queue));
        }
        log.info("Successfully added {} to {}", entity.getId(), queue);
        return leftPush;
    }

    /**
     * {@inheritDoc}
     *
     * <p>取出消息后写入备份哈希，并把消息 id 和领取时间写入 processing 集合。</p>
     */
    @Override
    public Object consumer(String queue) {
        // 从消息队列右侧取出一条消息
        RedisMessageQueueEntity message = (RedisMessageQueueEntity) redisTemplate.opsForList()
                .rightPop(RedisMqKeys.queueKey(queue));
        if (message == null) {
            log.warn("No messages to consume in {}", queue);
            return null;
        }

        // 将消息备份到 redis
        backupHashOperations.put(queue, message.getId(), message);

        // 检查备份是否成功
        Boolean hasBackup = backupHashOperations.hasKey(queue, message.getId());
        if (!Boolean.TRUE.equals(hasBackup)) {
            // 备份失败，将消息放回队列最右侧
            redisTemplate.opsForList()
                    .rightPush(RedisMqKeys.queueKey(queue), message);
            throw new RuntimeException(
                    "Failed to write backup hash for " + message.getId());
        }

        // 将消息添加到 redis 的 processing ZSET 中
        long currentTimeMillis = System.currentTimeMillis();
        Boolean added = processingZSetOperations
                .addIfAbsent(queue, message.getId(), currentTimeMillis);

        // 检查消息是否添加到 processing ZSET 中
        Double score = processingZSetOperations.score(queue, message.getId());
        if (score == null) {
            // 写入失败，将消息放回队列最右侧，再删除备份
            redisTemplate.opsForList()
                    .rightPush(RedisMqKeys.queueKey(queue), message);
            backupHashOperations.remove(queue, message.getId());
            throw new RuntimeException(
                    "Failed to add %s to the processing ZSET".formatted(message.getId()));
        }

        // 判断是新增到 processing ZSET 还是更新 score
        if (Boolean.TRUE.equals(added)) {
            log.debug("Successfully added {} to the processing ZSET", message.getId());
        } else {
            log.debug("{} already exists in the processing ZSET, " +
                    "original score not changed", message.getId());
        }

        log.info("Consumable message {}", message.getId());

        return message;
    }

    /**
     * {@inheritDoc}
     *
     * <p>备份和 processing 记录都删除成功时才返回 {@code true}。</p>
     */
    @Override
    public boolean ack(String queue, String messageId) {
        // 记录回滚所需的数据
        RedisMessageQueueEntity entity = backupHashOperations.get(queue, messageId);
        Double score = processingZSetOperations.score(queue, messageId);

        // 将数据从 back hash 中清除
        Long hashDeleted = backupHashOperations.remove(queue, messageId);
        Long processingDeleted = processingZSetOperations.remove(queue, messageId);

        // 判断所有删除是否成功
        boolean backupRemoved = Long.valueOf(1L).equals(hashDeleted);
        boolean processingRemoved = Long.valueOf(1L).equals(processingDeleted);

        // 备份和 processing 记录都删除成功才算确认完成
        if (backupRemoved && processingRemoved) {
            log.info("Acknowledged message {} from queue {}", messageId, queue);
            return true;
        }

        // 未全部删除成功，回滚已经删除的数据
        if (backupRemoved && entity != null) {
            backupHashOperations.put(queue, messageId, entity);
        }
        if (processingRemoved) {
            processingZSetOperations.restore(queue, messageId, score);
        }
        log.warn("Failed to acknowledge message {} from queue {}, rolled back",
                messageId, queue);

        return false;
    }

    /**
     * {@inheritDoc}
     *
     * <p>从备份中取出消息实体，先写入死信集合，再移出 processing 并清除备份。</p>
     */
    @Override
    public boolean dead(String queue, String messageId) {
        String deadKey = RedisMqKeys.deadKey(queue);

        // 取出备份中的消息实体，并记录回滚所需的 score
        RedisMessageQueueEntity entity = backupHashOperations.get(queue, messageId);
        if (entity == null) {
            return false;
        }
        Double score = processingZSetOperations.score(queue, messageId);

        // 先写入死信集合，score 为进入死信的时间，防止删除后入队失败导致消息丢失
        Boolean added = redisTemplate.opsForZSet()
                .add(deadKey, entity, System.currentTimeMillis());
        // add 为 null 表示写入失败；false 表示成员已存在、score 已更新
        boolean deadPushed = added != null;
        if (!deadPushed) {
            log.warn("Failed to push message {} to the dead letter set of queue {}",
                    messageId, queue);
            return false;
        }

        // 入死信成功后再移出 processing 并清除备份
        Long removedProcessingMessage = processingZSetOperations.remove(queue, messageId);
        Long deletedBackupHash = backupHashOperations.remove(queue, messageId);

        boolean processingRemoved = Long.valueOf(1L).equals(removedProcessingMessage);
        boolean backupRemoved = Long.valueOf(1L).equals(deletedBackupHash);

        if (processingRemoved && backupRemoved) {
            log.info("Moved message {} to the dead letter set of queue {}",
                    messageId, queue);
            return true;
        }

        // 未全部删除成功，回滚死信集合和其他已删除的数据
        redisTemplate.opsForZSet().remove(deadKey, entity);
        if (backupRemoved) {
            backupHashOperations.put(queue, messageId, entity);
        }
        if (processingRemoved) {
            processingZSetOperations.restore(queue, messageId, score);
        }
        log.warn("Failed to move message {} to the dead letter set of queue {}, rolled back",
                messageId, queue);

        return false;
    }

    /**
     * {@inheritDoc}
     *
     * <p>重投前先移出 processing 集合，避免扫描任务重复处理同一条消息。</p>
     */
    @Override
    public boolean resurrect(String queue, String messageId, long maxResurrect) {
        RedisMessageQueueEntity entity = backupHashOperations.get(queue, messageId);

        // 备份中已无该消息（可能已被 ack），清理残留的 processing 记录
        if (entity == null) {
            processingZSetOperations.remove(queue, messageId);
            return false;
        }

        long retryCount = entity.getResurrect() == null ? 0 : entity.getResurrect();
        if (retryCount >= maxResurrect) {
            return dead(queue, messageId);
        }

        // 记录回滚所需的 score
        Double score = processingZSetOperations.score(queue, messageId);

        // 先移出 processing，避免扫描任务重复处理同一条消息
        if (!Long.valueOf(1L).equals(processingZSetOperations.remove(queue, messageId))) {
            return false;
        }

        // 更新备份中的重投次数
        long updatedResurrect = retryCount + 1;
        entity.setResurrect(updatedResurrect);
        backupHashOperations.put(queue, messageId, entity);

        // 检查备份是否更新成功
        RedisMessageQueueEntity updated = backupHashOperations.get(queue, messageId);
        if (updated == null
                || !Long.valueOf(updatedResurrect).equals(updated.getResurrect())) {
            processingZSetOperations.restore(queue, messageId, score);
            log.warn("Failed to update message {} in the backup hash of queue {}",
                    messageId, queue);
            return false;
        }

        // 重新投递到队列
        Long pushed = redisTemplate.opsForList()
                .leftPush(RedisMqKeys.queueKey(queue), entity);
        if (pushed == null || pushed <= 0) {
            // 投递失败，恢复重投次数和 processing 记录
            entity.setResurrect(retryCount);
            backupHashOperations.put(queue, messageId, entity);
            processingZSetOperations.restore(queue, messageId, score);
            log.warn("Failed to push message {} back to queue {}", messageId, queue);
            return false;
        }

        return true;
    }

}
