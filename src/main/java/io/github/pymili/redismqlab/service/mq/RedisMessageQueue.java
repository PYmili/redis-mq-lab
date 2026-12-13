package io.github.pymili.redismqlab.service.mq;

/**
 * 基于 Redis List 的消息队列操作。
 *
 * <p>实现使用待消费列表、processing 集合、备份哈希和死信列表四类 key。</p>
 */
public interface RedisMessageQueue {

    /**
     * 发送消息到指定队列。
     *
     * @param queue   队列名
     * @param message 消息内容
     * @return 入队后的队列长度
     */
    Long producer(String queue, Object message);

    /**
     * 从队列取出一条消息，并写入 processing 集合。
     *
     * @param queue 队列名
     * @return 消息实体；队列为空时返回 {@code null}
     */
    Object consumer(String queue);

    /**
     * 确认消息处理完成，删除备份并移出 processing 集合。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 备份和 processing 记录是否都已删除
     */
    boolean ack(String queue, String messageId);

    /**
     * 将消息转入死信队列。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 是否成功移出 processing 并写入死信列表
     */
    boolean dead(String queue, String messageId);

    /**
     * 重新投递超时未确认的消息。
     *
     * <p>重试次数未达到 {@code maxResurrect} 时放回消费队列，达到上限后转入死信队列。</p>
     *
     * @param queue        队列名
     * @param messageId    消息 id
     * @param maxResurrect 最大重试次数
     * @return 是否完成重投或转入死信
     */
    boolean resurrect(String queue, String messageId, long maxResurrect);

}
