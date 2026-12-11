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

---

# 关于作者

> 源码猿（master336）—— 一个把「踩过的坑」写成「别人脚下的路」的技术作者。

## 一句话介绍

**源码猿（master336）**，现就职于**某公司**，担任**高级技术架构师 / 产品售前专家**（腾讯云开发者社区认证）。长期深耕 Java 后端与分布式架构，近年将主要精力投向 **AI Agent、大模型私有化部署与工程化落地**，坚持用「能跑通、可复现、讲原理」的标准写每一篇文章。

## 身份与平台

| 平台 | 主页 | 身份 / 荣誉 |
| --- | --- | --- |
| CSDN 博客 | [master336.blog.csdn.net](https://master336.blog.csdn.net) | 人工智能领域**新星创作者**，原力等级 **298**，累计获赞 **461** 次、评论 **86** 条 |
| 腾讯云开发者社区 | [cloud.tencent.com/developer/user/1558800](https://cloud.tencent.com/developer/user/1558800) | 认证作者 · 某公司｜高级技术架构师、产品售前专家 |

## 技术视野

作者的写作版图横跨「从底层到应用、从传统工程到 AI 原生」的完整链路：

- **后端与架构**：Java、Spring / SpringBoot / SpringCloud、微服务架构、Maven
- **数据与存储**：MySQL、Redis、PostgreSQL、Greenplum、GaussDB、ETL 与大数据处理
- **运维与基础设施**：Linux、Nginx、操作系统、网络协议（TCP/UDP、HTTP/HTTPS、OSI 七层模型）、RabbitMQ
- **前端与客户端**：JavaScript、CSS、Vue.js、HTML、Android、微信小程序
- **AI 与智能化**：机器学习、NLP、图像处理、数据分析、AIGC
- **AI 工程化（近期主线）**：AI Agent 架构与多智能体协同、Ollama / ComfyUI 私有大模型部署、MCP 协议、Skill 资产化、大模型评测与上下文召回

## 写作风格

不同于「Hello World 式」的速食教程，作者的文章有三个鲜明特点：

1. **讲透原理** —— 不满足于告诉你「怎么做」，更在意解释「为什么这么做」；
2. **给出可落地的工程** —— 完整目录结构、核心代码、硬件选型、避坑清单，拿来就能改；
3. **有数据、有出处** —— 明确区分哪些是实测、哪些是预测、哪些不可横向比较，拒绝拍脑袋结论。

近期在腾讯云开发者社区连续产出《用 CodeArts 把一个自托管云相册真正做完》《Ollama 私有大模型部署与生态配置完全指南》《从零构建 AI Agent：一份写给工程师的深度开发指南》《一次讲透 HTTP 与 HTTPS》等长文，几乎保持日更节奏。

## 联系方式

- CSDN：[https://master336.blog.csdn.net](https://master336.blog.csdn.net)
- 腾讯云开发者社区：[https://cloud.tencent.com/developer/user/1558800](https://cloud.tencent.com/developer/user/1558800)

---

## ☕ 支持作者

看到这里，说明你已经陪我读到了文章的最后。

如果这些文字曾经帮你**少踩一个坑、少熬一个夜、少走一次弯路**，那它就是有价值的。写作这件事，靠的不只是兴趣，还有一台够用的机器、几个付费的实验环境、以及愿意花在查证与实测上的时间。

**你的每一份支持，都会变成下一篇文章里的一个真实实验、一次更深入的拆解。**

> 不用有压力 —— 一杯咖啡的钱，就足够让我开心很久。
> 当然，一个点赞、一条评论、一次转发，同样是最好的鼓励。

### 打赏渠道

<div align="center">

| 微信支付 | 支付宝 |
| :---: | :---: |
| ![微信支付二维码](images/wx.png) | ![支付宝二维码](images/zfb.jpg) |
| *推荐使用微信支付* | *支持信用卡 / 花呗付款* |

</div>

### 不打烊的支持方式

如果不方便打赏，下面这些同样珍贵：

- 👍 **点赞** —— 让更多人看到这篇内容
- ⭐ **收藏** —— 下次要用时能第一时间找到
- 💬 **评论** —— 你的问题常常是下一篇选题的起点
- 🔗 **转发** —— 把有用的东西分享给需要的朋友

感谢每一位读到这里的人。我们下篇文章见。

---

*Made with ❤️ by 源码猿（master336）*
