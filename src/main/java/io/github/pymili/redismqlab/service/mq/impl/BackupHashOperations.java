package io.github.pymili.redismqlab.service.mq.impl;

import io.github.pymili.redismqlab.common.RedisMqKeys;
import io.github.pymili.redismqlab.entity.mq.RedisMessageQueueEntity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

/**
 * backup 哈希的操作封装。
 *
 * <p>field 为消息 id，value 为消息实体。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BackupHashOperations {

    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * 写入消息备份。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @param entity    消息实体
     */
    public void put(String queue, String messageId, RedisMessageQueueEntity entity) {
        redisTemplate.opsForHash()
                .put(RedisMqKeys.backupKey(queue), messageId, entity);
    }

    /**
     * 读取消息备份。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 消息实体；不存在时返回 {@code null}
     */
    public RedisMessageQueueEntity get(String queue, String messageId) {
        return (RedisMessageQueueEntity) redisTemplate.opsForHash()
                .get(RedisMqKeys.backupKey(queue), messageId);
    }

    /**
     * 判断备份中是否存在该消息。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 是否存在
     */
    public Boolean hasKey(String queue, String messageId) {
        return redisTemplate.opsForHash()
                .hasKey(RedisMqKeys.backupKey(queue), messageId);
    }

    /**
     * 从 backup 哈希中移除消息。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 删除的记录数
     */
    public Long remove(String queue, String messageId) {
        Long removed = redisTemplate.opsForHash()
                .delete(RedisMqKeys.backupKey(queue), messageId);

        // 消息不在 backup 中时提示
        if (!Long.valueOf(1L).equals(removed)) {
            log.warn("Message {} was not found in the backup hash of queue {}",
                    messageId, queue);
        }

        return removed;
    }

}
