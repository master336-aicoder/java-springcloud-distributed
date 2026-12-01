package com.example.consumer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.context.annotation.Bean;
import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.List;

/**
 * 静态服务实例列表：用于无注册中心的本地/测试环境验证 Feign + LoadBalancer。
 * 生产环境不需要此类——Nacos/Eureka 会自动提供服务实例列表。
 */
public class StaticServiceInstanceConfiguration {

    private static final String SERVICE_ID = "service-provider";

    @Value("${static.instances:127.0.0.1:8081}")
    private String instances;

    @Bean
    ServiceInstanceListSupplier staticSupplier() {
        List<ServiceInstance> list = Arrays.stream(instances.split(","))
                .map(s -> {
                    String[] parts = s.split(":");
                    return (ServiceInstance) new DefaultServiceInstance(
                            SERVICE_ID + "-" + s.replace(':', '-'),
                            SERVICE_ID, parts[0], Integer.parseInt(parts[1]), false);
                }).toList();
        return new ServiceInstanceListSupplier() {
            @Override public String getServiceId() { return SERVICE_ID; }
            @Override public Flux<List<ServiceInstance>> get() { return Flux.just(list); }
        };
    }
}
