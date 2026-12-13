package io.github.pymili.redismqlab.service.mq.impl;

import io.github.pymili.redismqlab.common.RedisMqKeys;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

/**
 * processing ZSET 的操作封装。
 *
 * <p>成员为消息 id，score 为领取时间戳。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ProcessingZSetOperations {

    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * 将消息加入 processing 集合。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @param score     领取时间戳
     * @return 是否为新增；成员已存在时返回 {@code false}，原 score 不变
     */
    public Boolean addIfAbsent(String queue, String messageId, long score) {
        return redisTemplate.opsForZSet()
                .addIfAbsent(RedisMqKeys.processingKey(queue), messageId, score);
    }

    /**
     * 查询消息在 processing 中的 score。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 领取时间戳；消息不存在时返回 {@code null}
     */
    public Double score(String queue, String messageId) {
        return redisTemplate.opsForZSet()
                .score(RedisMqKeys.processingKey(queue), messageId);
    }

    /**
     * 从 processing 集合中移除消息 id。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 移除的记录数
     */
    public Long remove(String queue, String messageId) {
        Long removed = redisTemplate.opsForZSet()
                .remove(RedisMqKeys.processingKey(queue), messageId);

        // 消息不在 processing 中时提示
        if (!Long.valueOf(1L).equals(removed)) {
            log.warn("Message {} was not found in the processing ZSET of queue {}",
                    messageId, queue);
        }

        return removed;
    }

    /**
     * 将消息重新写入 processing 集合。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @param score     原领取时间，为 {@code null} 时使用当前时间
     */
    public void restore(String queue, String messageId, Double score) {
        double restoreScore = score == null ? System.currentTimeMillis() : score;
        redisTemplate.opsForZSet()
                .add(RedisMqKeys.processingKey(queue), messageId, restoreScore);
    }

}
