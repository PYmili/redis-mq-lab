package io.github.pymili.redismqlab.entity.mq;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 存放在 Redis 中的消息实体。
 *
 * <p>{@code resurrect} 记录消息因处理超时被重新投递的次数；达到上限后，消息转入死信队列。</p>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RedisMessageQueueEntity {

    /**
     * 消息内容。
     */
    private Object message;

    /**
     * 消息唯一标识。
     */
    private String id;

    /**
     * 已重投次数，新建消息为 0。
     */
    private Long resurrect;

}
