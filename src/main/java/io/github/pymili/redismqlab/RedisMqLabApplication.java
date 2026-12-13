package io.github.pymili.redismqlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 应用启动类。
 *
 * <p>{@link EnableScheduling} 用于启用定时任务，{@link io.github.pymili.redismqlab.task.mq.ProcessingScannerTask}
 * 依赖该配置扫描超时的 processing 消息。</p>
 */
@SpringBootApplication
@EnableScheduling
public class RedisMqLabApplication {

    /**
     * 启动 Spring Boot 应用。
     *
     * @param args 启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(RedisMqLabApplication.class, args);
    }

}
