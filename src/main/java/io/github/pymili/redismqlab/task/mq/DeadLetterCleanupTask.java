package io.github.pymili.redismqlab.task.mq;

import io.github.pymili.redismqlab.common.RedisMqKeys;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 死信集合清理任务。
 *
 * <p>{@code redis:mq:{queue}:dead} 的 score 为进入死信的时间，超过 {@link #RETENTION_MS}
 * 仍未处理的死信会被清除。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterCleanupTask {

    /**
     * 死信保留时长：超过该时长仍未处理的消息会被清除。
     */
    private static final long RETENTION_MS = 24 * 60 * 60 * 1000L;

    /**
     * SCAN 每次返回的 key 数量提示。
     */
    private static final long SCAN_COUNT = 100L;

    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * 扫描所有队列的死信集合，清除过期的死信。
     * 每隔 10 秒执行一次，间隔以上一次执行结束时间为基准。
     */
    @Scheduled(fixedDelay = 10000)
    public void cleanup() {
        // 早于该时间点进入死信的消息视为过期
        long deadline = System.currentTimeMillis() - RETENTION_MS;

        // 使用 SCAN 分批遍历死信 key，避免 KEYS 阻塞 Redis
        try (Cursor<String> cursor = redisTemplate.scan(
                ScanOptions.scanOptions()
                        .match(RedisMqKeys.deadKeyPattern())
                        .count(SCAN_COUNT)
                        .build())) {
            while (cursor.hasNext()) {
                String deadKey = cursor.next();

                // score 为进入死信的时间，按分数区间删除过期消息
                Long removed = redisTemplate.opsForZSet()
                        .removeRangeByScore(deadKey, 0, deadline);
                if (removed != null && removed > 0) {
                    log.info("Removed {} expired messages from {}", removed, deadKey);
                }
            }
        }
    }

}
