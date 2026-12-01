package com.example.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;

/** API 网关：Java DSL 声明路由（与 yml 二选一，此处用 DSL 便于注释讲解） */
@SpringBootApplication
public class GatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }

    /**
     * 路由三要素：id / predicate（匹配条件）/ uri（目标地址，lb:// 表示负载均衡到注册服务）
     */
    @Bean
    public RouteLocator customRouteLocator(RouteLocatorBuilder builder) {
        return builder.routes()
                .route("provider_route", r -> r
                        .path("/provider/**")
                        .filters(f -> f
                                .stripPrefix(1)          // 去掉 /provider 前缀再转发
                                .addRequestHeader("X-Gateway", "spring-cloud-gateway")
                                .rewritePath("/(?<segment>.*)", "/api/${segment}"))
                        .uri("lb://service-provider"))
                .route("consumer_route", r -> r
                        .path("/consumer/**")
                        .filters(f -> f.stripPrefix(1))
                        .uri("lb://service-consumer"))
                .build();
    }
}
