package com.example.gateway;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 自定义全局过滤器：基于固定窗口计数器的简易限流（教学用）。
 * 生产环境推荐用 Redis + Lua 滑动窗口，或用 Sentinel 的网关流控。
 *
 * 同时演示 Gateway 过滤器链的核心契约：
 * - GlobalFilter：对所有路由生效
 * - Ordered.getOrder()：决定执行顺序（值越小越先执行）
 * - 返回 Mono<Void> 的响应式链
 */
@Component
public class RateLimitGlobalFilter implements GlobalFilter, Ordered {

    /** 窗口长度 10 秒，最多 20 次请求 */
    private static final long WINDOW_MS = 10_000;
    private static final int MAX_REQUESTS = 20;

    private final Map<String, Window> counters = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        String key = path; // 教学简化：按路径限流；生产应按用户/IP/租户维度
        long now = Instant.now().toEpochMilli();

        Window w = counters.compute(key, (k, old) -> {
            if (old == null || now - old.start >= WINDOW_MS) {
                return new Window(now, 1);
            }
            old.count++;
            return old;
        });

        if (w.count > MAX_REQUESTS) {
            exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS); // 429
            exchange.getResponse().getHeaders().add("X-RateLimit", "exceeded");
            return exchange.getResponse().setComplete();
        }
        exchange.getResponse().getHeaders().add("X-RateLimit-Remaining",
                String.valueOf(Math.max(0, MAX_REQUESTS - w.count)));
        return chain.filter(exchange);
    }

    @Override
    public int getOrder() {
        return -100; // 在路由过滤之前执行
    }

    private static class Window {
        final long start;
        int count;
        Window(long start, int count) {
            this.start = start;
            this.count = count;
        }
    }
}
