package io.github.pymili.redismqlab.task.mq;

import io.github.pymili.redismqlab.common.RedisMqKeys;
import io.github.pymili.redismqlab.service.mq.RedisMessageQueue;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * processing 集合扫描任务。
 *
 * <p>消费者取走消息后，消息 id 会写入 {@code redis:mq:{queue}:processing}，score 为领取时间戳。
 * 消息超过 {@link #TIMEOUT_MS} 仍未 ack 时，本任务将其重新投递回消费队列；重试次数达到
 * {@link #MAX_RESURRECT} 后，转入死信队列 {@code redis:mq:{queue}:dead}。</p>
 */
@Component
@RequiredArgsConstructor
public class ProcessingScannerTask {

    /**
     * 消息处理超时时间：超过该时长仍未 ack 的消息视为处理失败。
     */
    private static final long TIMEOUT_MS = 3000L;

    /**
     * 消息最大重试次数：达到该次数后转入死信队列。
     */
    private static final long MAX_RESURRECT = 3L;

    /**
     * SCAN 每次返回的 key 数量提示。
     */
    private static final long SCAN_COUNT = 100L;

    private final RedisTemplate<String, Object> redisTemplate;

    private final RedisMessageQueue redisMessageQueue;

    /**
     * 扫描所有队列的 processing 集合，处理超时未确认的消息。
     * 每隔 5 秒执行一次，间隔以上一次执行结束时间为基准。
     */
    @Scheduled(fixedDelay = 5000)
    public void scanner() {
        // 早于该时间点写入 processing 的消息视为超时
        long deadline = System.currentTimeMillis() - TIMEOUT_MS;

        // 使用 SCAN 分批遍历 processing key，避免 KEYS 阻塞 Redis
        try (Cursor<String> cursor = redisTemplate.scan(
                ScanOptions.scanOptions()
                        .match(RedisMqKeys.processingKeyPattern())
                        .count(SCAN_COUNT)
                        .build())) {
            while (cursor.hasNext()) {
                String processingKey = cursor.next();

                // ZSet 的 score 是领取时间戳，按分数区间取出已超时的消息 id
                Set<Object> expiredMessageIds = redisTemplate.opsForZSet()
                        .rangeByScore(processingKey, 0, deadline);
                if (expiredMessageIds == null || expiredMessageIds.isEmpty()) {
                    continue;
                }

                // 从 redis:mq:{queue}:processing 中截取出队列名
                String queue = RedisMqKeys.queueFromProcessingKey(processingKey);

                // 未达重试上限则重新入队，达到上限则转入死信队列
                for (Object messageId : expiredMessageIds) {
                    redisMessageQueue.resurrect(queue, messageId.toString(), MAX_RESURRECT);
                }
            }
        }
    }

}
