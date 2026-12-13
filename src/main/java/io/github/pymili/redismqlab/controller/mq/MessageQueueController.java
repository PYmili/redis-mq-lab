package io.github.pymili.redismqlab.controller.mq;

import io.github.pymili.redismqlab.common.ApiResponse;
import io.github.pymili.redismqlab.dto.mq.ProducerDTO;
import io.github.pymili.redismqlab.service.mq.RedisMessageQueue;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

/**
 * 消息队列 HTTP 接口。
 *
 * <p>队列名由路径参数 {@code queue} 指定，所有响应统一用 {@link ApiResponse} 包装。</p>
 */
@RestController
@RequiredArgsConstructor
@RequestMapping("/mq")
public class MessageQueueController {

    private final RedisMessageQueue redisMessageQueue;

    /**
     * 发送消息到指定队列。
     *
     * @param queue 队列名
     * @param dto   消息内容
     * @return 统一响应，data 为入队后的队列长度
     */
    @PostMapping("/producer/{queue}")
    public ApiResponse<?> producer(@PathVariable String queue,
                                   @Valid @RequestBody ProducerDTO dto) {
        return ApiResponse.success(redisMessageQueue.producer(queue, dto));
    }

    /**
     * 从指定队列取出一条消息。
     *
     * @param queue 队列名
     * @return 统一响应，data 为消息实体；队列为空时 data 为 {@code null}
     */
    @PostMapping("/consumer/{queue}")
    public ApiResponse<?> consumer(@PathVariable String queue) {
        return ApiResponse.success(redisMessageQueue.consumer(queue));
    }

    /**
     * 确认消息已处理，删除备份和 processing 记录。
     *
     * @param queue     队列名
     * @param messageId 消息 id
     * @return 统一响应，data 表示确认是否成功
     */
    @PostMapping("/ack/{queue}/{messageId}")
    public ApiResponse<?> ack(@PathVariable String queue,
                              @PathVariable String messageId) {
        return ApiResponse.success(redisMessageQueue.ack(queue, messageId));
    }

}
