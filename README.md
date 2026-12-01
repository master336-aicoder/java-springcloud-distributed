# Spring Cloud 微服务分布式实践

本仓库是技术博客《Spring Cloud 微服务分布式深度实践：从注册发现到分布式事务》的配套代码，覆盖七个核心主题：

1. **微服务基础与 Spring Cloud 全景**
2. **服务注册与发现**：Nacos / Eureka 的 CAP 取舍
3. **配置中心**：Nacos Config 与动态刷新
4. **API 网关**：Spring Cloud Gateway 的路由、过滤器、限流
5. **服务调用**：OpenFeign + Spring Cloud LoadBalancer（已取代 Ribbon）
6. **熔断与限流**：Sentinel / Resilience4j
7. **分布式事务**：Seata AT/TCC/SAGA + 本地消息表/事务消息

> 所有代码已在 **JDK 21.0.2 + Spring Boot 3.2.12 + Spring Cloud 2023.0.6** 上真实编译；关键行为在麒麟 V10 测试服务器上实测验证，输出存于 `sc-demo/output/`。

## 目录结构

```text
.
├── README.md                              # 本文件
├── SpringCloud微服务分布式深度实践.md      # 完整技术博客（约 800 行，含原理/代码/实测输出/配图）
├── images/                                # 9 张技术配图（架构/CAP/配置刷新/网关/Feign/熔断/Seata/事务）
└── sc-demo/                               # 多模块 Maven 工程
    ├── pom.xml                            # 父 POM：版本基线统一管理
    ├── common/                            # 公共 DTO（ApiResponse）
    ├── service-provider/                  # 服务提供者：Nacos 注册 + REST API
    ├── service-consumer/                  # 服务消费者：OpenFeign + LoadBalancer
    ├── gateway/                           # API 网关：路由 + 限流过滤器
    ├── config-client/                     # 配置中心客户端：动态刷新
    ├── resilience4j-demo/                 # 熔断/限流/重试
    ├── seata-demo/                        # 分布式事务 AT/TCC/SAGA 语义
    └── output/                            # 测试服务器真实运行输出（5 份）
```

## 版本基线

| 组件 | 版本 | 说明 |
|---|---|---|
| JDK | 21.0.2 LTS | 本机与服务器一致 |
| Spring Boot | 3.2.12 | 与 Cloud 2023.0.x 兼容 |
| Spring Cloud | 2023.0.6 (Leyton) | 官方兼容矩阵支持 Boot 3.2.x |
| Spring Cloud Alibaba | 2023.0.1.3 | Nacos/Sentinel/Seata 来源 |
| Maven | 3.9.9 | 无需 wrapper，服务器安装于 /opt/maven |
| Nacos Server | 2.4.3 | standalone 内置 Derby，无需 MySQL |

## 快速开始

### 1. 编译

```bash
export JAVA_HOME=/path/to/jdk-21
cd sc-demo
mvn -q -DskipTests clean package
# 产出 7 个 jar：common 为 DTO 库，其余 6 个为可执行服务
```

### 2. 启动 Nacos（standalone）

```bash
java -Xmx512m -Dnacos.standalone=true -jar nacos-server.jar
# 默认端口 8848，内置 Derby，控制台 http://127.0.0.1:8848/nacos
```

### 3. 启动服务（端口可复制多实例验证负载均衡）

```bash
# provider 两个实例验证轮询
java -jar service-provider/target/service-provider-1.0.0.jar --SERVER_PORT=8081
java -jar service-provider/target/service-provider-1.0.0.jar --SERVER_PORT=8087
java -jar service-consumer/target/service-consumer-1.0.0.jar --SERVER_PORT=8082
java -jar gateway/target/gateway-1.0.0.jar --SERVER_PORT=8083
java -jar config-client/target/config-client-1.0.0.jar --SERVER_PORT=8084
java -jar resilience4j-demo/target/resilience4j-demo-1.0.0.jar --SERVER_PORT=8085
java -jar seata-demo/target/seata-demo-1.0.0.jar --SERVER_PORT=8086
```

> 端口说明：本文测试服务器的 8080 被现有服务占用，因此示例使用 8081–8087。本地运行可按需调整。

### 4. 验证要点

```bash
# 服务注册发现（应看到 2 个 provider 实例）
curl 'http://127.0.0.1:8848/nacos/v1/ns/instance/list?serviceName=service-provider'

# Feign + LoadBalancer 轮询（servedBy 字段在 8081/8087 间交替）
curl 'http://127.0.0.1:8082/consumer/hello?name=LB'

# Gateway lb:// 路由（Java DSL stripPrefix + rewritePath + 负载均衡）
curl 'http://127.0.0.1:8083/provider/hello?name=GW'

# 配置动态刷新：先发布配置，再观察值变化（服务不重启）
curl -X POST 'http://127.0.0.1:8848/nacos/v1/cs/configs' \
  -d 'dataId=config-client.yaml' -d 'group=DEFAULT_GROUP' \
  --data-urlencode 'content=app:
  config:
    message: changed
    version: "3"
    feature:
      enabled: true'
curl 'http://127.0.0.1:8084/config'

# 熔断降级（异常类型会从 IllegalStateException 变为 CallNotPermittedException）
for i in $(seq 1 8); do curl -s "http://127.0.0.1:8085/flaky?fail=true"; echo; done

# SAGA 补偿（失败时逆序执行补偿）
curl 'http://127.0.0.1:8086/saga/order?failAtStep3=true'
```

## 实测验证输出

`sc-demo/output/` 保存了测试服务器上的真实输出：

| 文件 | 内容 |
|---|---|
| `server-full-verification.txt` | 服务注册、Feign 轮询、Gateway 路由、配置值 |
| `server-config-refresh.txt` | 配置热更新前后对比 |
| `server-resilience4j.txt` | 熔断状态转换与限流降级证据 |
| `server-seata-modes.txt` | AT/TCC/SAGA 响应与补偿日志 |
| `server-gateway-and-env.txt` | 环境信息、编译产物、限流状态码序列 |

## 关键坑点（已在博客详述）

- **Gateway `lb://` 返回 503**：Spring Cloud 2023.x 需显式引入 `spring-cloud-starter-loadbalancer`。
- **bootstrap.yml 不生效**：Spring Cloud 2022+ 改用 `spring.config.import`。
- **Feign 找不到实例**：检查 Nacos 注册、LoadBalancer 依赖、namespace/group 一致性。
- **Nacos 配置不刷新**：检查 `@RefreshScope`、`@ConfigurationProperties` 与长轮询。

## 验证边界

- Seata 示例用**内存模拟**分支事务语义，未部署真实 TC + 数据库；生产接入需 seata-server + undo_log 表。
- Sentinel 部分为规则配置示例；熔断实测使用 Resilience4j。
- 服务注册发现、配置刷新、网关路由/限流、Feign 负载均衡、熔断限流均为真实运行验证。

## 技术依据

Spring 官方版本兼容矩阵、Spring Cloud Alibaba 版本说明、Nacos 一致性协议文档、各组件官方文档。详见博客"可靠来源"章节。
