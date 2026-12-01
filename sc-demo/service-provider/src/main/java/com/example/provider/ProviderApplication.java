package com.example.provider;

import com.example.common.ApiResponse;
import jakarta.annotation.PostConstruct;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.serviceregistry.Registration;
import org.springframework.web.bind.annotation.*;

import java.net.InetAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 服务提供者：注册到 Nacos，暴露 REST API。
 * 启动两个实例（不同 port）可观察 LoadBalancer 的轮询效果。
 */
@SpringBootApplication
@RestController
@RequestMapping("/api")
public class ProviderApplication {

    private final DiscoveryClient discoveryClient;
    private final Registration registration;
    private final AtomicInteger counter = new AtomicInteger();

    public ProviderApplication(DiscoveryClient discoveryClient,
                               org.springframework.beans.factory.ObjectProvider<Registration> registration) {
        this.discoveryClient = discoveryClient;
        // 无注册中心时（如本地/单测）提供空实现，保证服务仍可独立启动
        this.registration = registration.getIfAvailable(() -> new NoopRegistration());
    }

    /** 无注册中心环境使用的空实现，仅返回本地回环地址 */
    static class NoopRegistration implements Registration {
        public String getServiceId() { return "service-provider(standalone)"; }
        public String getHost() { return "127.0.0.1"; }
        public int getPort() { return 8081; }
        public boolean isSecure() { return false; }
        public java.net.URI getUri() { return java.net.URI.create("http://127.0.0.1:8081"); }
        public java.util.Map<String, String> getMetadata() { return java.util.Map.of(); }
        public String getScheme() { return "http"; }
        public void setMetadata(java.util.Map<String, String> metadata) { }
    }

    public static void main(String[] args) {
        SpringApplication.run(ProviderApplication.class, args);
    }

    /** 打印本实例注册信息，便于日志取证 */
    @PostConstruct
    public void report() {
        System.out.println("[PROVIDER] service=" + registration.getServiceId()
                + " host=" + registration.getHost() + " port=" + registration.getPort());
    }

    @GetMapping("/hello")
    public ApiResponse<String> hello(@RequestParam(defaultValue = "World") String name) {
        int n = counter.incrementAndGet();
        String instance = registration.getHost() + ":" + registration.getPort();
        return ApiResponse.ok("Hello, " + name + "! (call#" + n + ")", instance);
    }

    /** 模拟慢调用，供熔断/超时演示 */
    @GetMapping("/slow")
    public ApiResponse<String> slow(@RequestParam(defaultValue = "500") int ms) {
        String instance = registration.getHost() + ":" + registration.getPort();
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return ApiResponse.ok("slow done after " + ms + "ms", instance);
    }

    /** 暴露注册中心里的服务列表，验证服务发现 */
    @GetMapping("/services")
    public Map<String, Object> services() {
        List<String> names = discoveryClient.getServices();
        return Map.of(
                "services", names,
                "thisInstance", registration.getHost() + ":" + registration.getPort()
        );
    }
}
