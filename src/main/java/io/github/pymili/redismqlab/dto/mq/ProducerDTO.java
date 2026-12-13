package io.github.pymili.redismqlab.dto.mq;

import jakarta.validation.constraints.NotBlank;

/**
 * 生产者发送消息的请求体。
 *
 * <p>队列名由路径参数提供，请求体只包含消息内容。</p>
 *
 * @param message 消息内容，不能为空白
 */
public record ProducerDTO(
        @NotBlank(message = "消息内容不能为空")
        String message
) {
}
