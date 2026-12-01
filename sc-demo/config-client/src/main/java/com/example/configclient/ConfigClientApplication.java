package com.example.configclient;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 配置中心客户端：Nacos Config 动态刷新演示。
 *
 * 关键点：
 * 1. @RefreshScope 让 Bean 在配置变更时被刷新重建（针对 @Value 注入）
 * 2. 每次请求读取 app.config.* 可观察配置热更新效果
 */
@SpringBootApplication
@RestController
@RefreshScope
public class ConfigClientApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConfigClientApplication.class, args);
    }

    @Value("${app.config.message:default-message}")
    private String message;

    @Value("${app.config.version:1}")
    private String version;

    @Value("${app.config.feature.enabled:false}")
    private boolean featureEnabled;

    /** 读取当前生效配置。修改 Nacos 配置后再次请求，观察值变化 */
    @GetMapping("/config")
    public String config() {
        return "message=" + message
                + ", version=" + version
                + ", featureEnabled=" + featureEnabled;
    }
}
