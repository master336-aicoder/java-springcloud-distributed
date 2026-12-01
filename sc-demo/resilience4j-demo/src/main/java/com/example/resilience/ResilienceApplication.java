package com.example.resilience;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.github.resilience4j.retry.annotation.Retry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 熔断/限流/重试示例：Resilience4j（函数式、轻量、无状态耦合，Spring Boot 3 首选）。
 * 与 Sentinel 的差异见博客对比表：Sentinel 偏控制台规则治理，Resilience4j 偏代码声明式。
 */
@SpringBootApplication
@RestController
public class ResilienceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ResilienceApplication.class, args);
    }

    private final AtomicInteger failures = new AtomicInteger();

    /**
     * CircuitBreaker：失败率达到阈值后打开 circuit，后续调用直接降级。
     * fallbackMethod 签名的最后一个参数必须是 Throwable。
     */
    @GetMapping("/flaky")
    @CircuitBreaker(name = "backendA", fallbackMethod = "flakyFallback")
    @Retry(name = "backendA")
    public String flaky(@RequestParam(defaultValue = "true") boolean fail) {
        int n = failures.incrementAndGet();
        if (fail) {
            throw new IllegalStateException("模拟下游失败 #" + n);
        }
        return "成功，第 " + n + " 次调用";
    }

    public String flakyFallback(boolean fail, Throwable t) {
        return "FALLBACK: 下游不可用，已降级 (" + t.getClass().getSimpleName() + ")";
    }

    /** RateLimiter：限制每秒请求数，超限调用 fallback */
    @GetMapping("/limited")
    @RateLimiter(name = "backendA", fallbackMethod = "limitedFallback")
    public String limited() {
        return "限流器内：请求被放行";
    }

    public String limitedFallback(Throwable t) {
        return "FALLBACK: 请求过于频繁 (" + t.getClass().getSimpleName() + ")";
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "UP", "module", "resilience4j-demo");
    }
}
