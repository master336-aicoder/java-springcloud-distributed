package com.example.consumer;

import com.example.common.ApiResponse;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.loadbalancer.LoadBalancerClient;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/** 服务消费者：OpenFeign 声明式调用 + LoadBalancer 客户端负载均衡 */
@SpringBootApplication
@EnableFeignClients
// 生产/服务器环境：不启用静态实例配置，由 Nacos Discovery 自动提供服务列表。
// 本地无注册中心调试时可临时打开下面的注解（并提供 static.instances 参数）：
// @org.springframework.cloud.loadbalancer.annotation.LoadBalancerClient(
//         name = "service-provider", configuration = StaticServiceInstanceConfiguration.class)
@RestController
@RequestMapping("/consumer")
public class ConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerApplication.class, args);
    }

    /**
     * OpenFeign 声明式客户端：接口即客户端。
     * name 指向服务提供者在注册中心的 serviceId；
     * Spring Cloud LoadBalancer 自动替换 Ribbon（后者已停止演进）。
     * 本地无注册中心时，@LoadBalancerClient 指定的静态实例配置生效；
     * 生产环境删除该注解即可自动使用 Nacos 服务发现。
     */
    @FeignClient(name = "service-provider")
    public interface ProviderClient {
        @GetMapping("/api/hello")
        ApiResponse<String> hello(@RequestParam("name") String name);

        @GetMapping("/api/slow")
        ApiResponse<String> slow(@RequestParam("ms") int ms);
    }

    private final ProviderClient providerClient;
    private final LoadBalancerClient loadBalancerClient;
    private final DiscoveryClient discoveryClient;

    public ConsumerApplication(ProviderClient providerClient,
                               LoadBalancerClient loadBalancerClient,
                               DiscoveryClient discoveryClient) {
        this.providerClient = providerClient;
        this.loadBalancerClient = loadBalancerClient;
        this.discoveryClient = discoveryClient;
    }

    /** 通过 Feign 调用，连续调用可观察轮询到不同 provider 实例 */
    @GetMapping("/hello")
    public ApiResponse<String> hello(@RequestParam(defaultValue = "Feign") String name) {
        ApiResponse<String> resp = providerClient.hello(name);
        // servedBy 保留 provider 实例地址，便于观察负载均衡轮询到了哪个实例
        return ApiResponse.ok(resp.data(), "consumer-via-feign -> " + resp.servedBy());
    }

    /** 手动演示 LoadBalancer 的选择过程（choose 返回具体实例） */
    @GetMapping("/lb")
    public Map<String, Object> loadBalancer(@RequestParam(defaultValue = "service-provider") String service) {
        ServiceInstance instance = loadBalancerClient.choose(service);
        List<ServiceInstance> all = discoveryClient.getInstances(service);
        return Map.of(
                "service", service,
                "chosen", instance == null ? "NONE" : instance.getHost() + ":" + instance.getPort(),
                "allInstances", all.stream().map(i -> i.getHost() + ":" + i.getPort()).toList()
        );
    }

    /** 通过 Feign 调用慢接口，供上层熔断演示 */
    @GetMapping("/slow")
    public ApiResponse<String> slow(@RequestParam(defaultValue = "500") int ms) {
        return providerClient.slow(ms);
    }
}
