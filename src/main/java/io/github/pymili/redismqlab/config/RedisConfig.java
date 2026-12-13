package io.github.pymili.redismqlab.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import tools.jackson.databind.jsontype.BasicPolymorphicTypeValidator;
import tools.jackson.databind.jsontype.PolymorphicTypeValidator;

/**
 * Redis 序列化与模板配置。
 *
 * <p>key 和 hash key 使用字符串序列化，value 和 hash value 使用 Jackson JSON 序列化。
 * JSON 中通过 {@code @class} 记录具体类型，使消息实体在读取时能够还原。</p>
 */
@Configuration
public class RedisConfig {

    /**
     * 允许参与多态反序列化的类型包前缀。
     */
    private static final String[] ALLOWED_TYPE_PREFIXES = {
            "io.github.pymili.redismqlab.",
            "java.lang.",
            "java.util."
    };

    /**
     * 创建应用使用的 {@link RedisTemplate}。
     *
     * @param connectionFactory Spring Boot 自动配置的 Redis 连接工厂
     * @return 字符串 key、JSON value 的模板
     */
    @Bean
    public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);

        // key 使用普通字符串，便于在 redis-cli 中查看
        template.setKeySerializer(new StringRedisSerializer());
        template.setHashKeySerializer(new StringRedisSerializer());

        // value 与 hash value 使用 JSON，@class 记录具体类型
        GenericJacksonJsonRedisSerializer jsonSerializer = GenericJacksonJsonRedisSerializer.builder()
                .enableDefaultTyping(polymorphicTypeValidator())
                .typePropertyName("@class")
                .build();
        template.setValueSerializer(jsonSerializer);
        template.setHashValueSerializer(jsonSerializer);

        return template;
    }

    /**
     * 构建多态反序列化校验器，只放行应用自身和 JDK 常用包。
     *
     * @return 类型校验器
     */
    private PolymorphicTypeValidator polymorphicTypeValidator() {
        BasicPolymorphicTypeValidator.Builder builder = BasicPolymorphicTypeValidator.builder();
        for (String prefix : ALLOWED_TYPE_PREFIXES) {
            builder.allowIfSubType(prefix);
        }
        return builder.build();
    }
}
