package io.github.pymili.redismqlab.common;

/**
 * Redis 消息队列 key 的公共定义。
 *
 * <p>所有队列 key 以 {@code redis:mq:{queue}} 为基础，按用途追加不同后缀。</p>
 */
public final class RedisMqKeys {

    /**
     * 队列 key 前缀。
     */
    public static final String QUEUE_KEY_PREFIX = "redis:mq:";

    /**
     * processing 集合的 key 后缀。
     */
    public static final String PROCESSING_SUFFIX = ":processing";

    /**
     * 备份哈希的 key 后缀。
     */
    public static final String BACKUP_SUFFIX = ":backup";

    /**
     * 死信集合的 key 后缀。
     */
    public static final String DEAD_SUFFIX = ":dead";

    /**
     * 工具类不允许实例化。
     */
    private RedisMqKeys() {
    }

    /**
     * 构造待消费列表的 key。
     *
     * @param queue 队列名
     * @return {@code redis:mq:{queue}}
     */
    public static String queueKey(String queue) {
        return QUEUE_KEY_PREFIX + queue;
    }

    /**
     * 构造 processing 集合的 key。
     *
     * @param queue 队列名
     * @return {@code redis:mq:{queue}:processing}
     */
    public static String processingKey(String queue) {
        return queueKey(queue) + PROCESSING_SUFFIX;
    }

    /**
     * 构造备份哈希的 key。
     *
     * @param queue 队列名
     * @return {@code redis:mq:{queue}:backup}
     */
    public static String backupKey(String queue) {
        return queueKey(queue) + BACKUP_SUFFIX;
    }

    /**
     * 构造死信集合的 key。
     *
     * @param queue 队列名
     * @return {@code redis:mq:{queue}:dead}
     */
    public static String deadKey(String queue) {
        return queueKey(queue) + DEAD_SUFFIX;
    }

    /**
     * 构造匹配所有队列 processing 集合的 key 模式。
     *
     * @return {@code redis:mq:*:processing}
     */
    public static String processingKeyPattern() {
        return QUEUE_KEY_PREFIX + "*" + PROCESSING_SUFFIX;
    }

    /**
     * 从 processing 集合的 key 中解析队列名。
     *
     * @param processingKey processing 集合的 key
     * @return 队列名
     */
    public static String queueFromProcessingKey(String processingKey) {
        return processingKey.substring(QUEUE_KEY_PREFIX.length(),
                processingKey.length() - PROCESSING_SUFFIX.length());
    }

    /**
     * 构造匹配所有队列死信集合的 key 模式。
     *
     * @return {@code redis:mq:*:dead}
     */
    public static String deadKeyPattern() {
        return QUEUE_KEY_PREFIX + "*" + DEAD_SUFFIX;
    }

}
