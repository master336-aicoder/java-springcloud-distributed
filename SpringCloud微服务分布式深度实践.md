# Spring Cloud 微服务分布式深度实践：从注册发现到分布式事务

> **写在前面**：本文围绕七个核心主题——微服务基础、服务注册发现（CAP 取舍）、配置中心、API 网关、服务调用与负载均衡、熔断限流、分布式事务——由浅入深展开。所有示例代码位于 `sc-demo/`，已在 **JDK 21.0.2 + Spring Boot 3.2.12 + Spring Cloud 2023.0.6** 上真实编译；关键行为（服务注册、负载均衡轮询、网关路由、配置热更新、熔断限流、事务补偿）在测试服务器 **192.168.1.11（麒麟 V10）** 上实测验证，命令行输出均为原样摘录。

---

## 目录

- [0. 环境与版本基线](#0-环境与版本基线)
- [1. 微服务基础与 Spring Cloud 全景](#1-微服务基础与-spring-cloud-全景)
- [2. 服务注册与发现：Nacos / Eureka 的 CAP 取舍](#2-服务注册与发现nacos--eureka-的-cap-取舍)
- [3. 配置中心：Nacos Config 与动态刷新](#3-配置中心nacos-config-与动态刷新)
- [4. API 网关：Spring Cloud Gateway](#4-api-网关spring-cloud-gateway)
- [5. 服务调用：OpenFeign 与负载均衡](#5-服务调用openfeign-与负载均衡)
- [6. 熔断与限流：Sentinel / Resilience4j](#6-熔断与限流sentinel--resilience4j)
- [7. 分布式事务：Seata 与最终一致性](#7-分布式事务seata-与最终一致性)
- [8. 生产实践总结与选型速查](#8-生产实践总结与选型速查)
- [附录：源码、验证输出与可靠来源](#附录源码验证输出与可靠来源)

---

## 0. 环境与版本基线

### 0.1 版本选型（最容易踩坑的一步）

Spring Cloud 采用"发布列车（Release Train）"模式，版本必须与 Spring Boot 严格对齐。**版本不匹配是 Spring Cloud 项目最常见的启动失败原因**。本文选定：

| 组件 | 版本 | 选择理由 |
|---|---|---|
| JDK | 21.0.2 LTS | 本机与测试服务器一致，长期支持 |
| Spring Boot | 3.2.12 | 与 Cloud 2023.0.x 兼容的成熟补丁版 |
| Spring Cloud | 2023.0.6（Leyton） | 官方兼容矩阵明确支持 Boot 3.2.x |
| Spring Cloud Alibaba | 2023.0.1.3 | 对应 Cloud 2023.0.x（Nacos/Sentinel/Seata 来源） |
| Nacos Server | 2.4.3 | standalone 模式内置 Derby，无需 MySQL 即可验证 |

官方兼容矩阵（摘录 spring.io）：

```text
2024.0.x (Moorgate) -> Boot 3.4.x
2023.0.x (Leyton)   -> Boot 3.2.x, 3.3.x   ← 本文选择
2022.0.x (Kilburn)  -> Boot 3.0.x, 3.1.x
```

> 核验时间 2026-11。官方页面当前已发布 2026.0.0（Boot 4.1.x），但 2023.0.x/2024.0.x 已进入 EOL。本文选择 2023.0.x 是为了在 **JDK 21 + Boot 3.2** 上获得稳定、可复现的验证环境；生产应选当时受支持的最新版。

### 0.2 实测环境

```text
本机：JDK 21.0.2（Windows）
服务器：Kylin Linux Advanced Server V10 (Lance) / x86_64
       openjdk 21.0.2 / Apache Maven 3.9.9（安装于 /opt/maven）
       Nacos Server 2.4.3 standalone（内置 Derby，端口 8848）
```

7 个模块全部 `mvn clean package` 成功，产出 7 个可执行 jar（`common` 为 DTO 库，其余 6 个为服务）。

---

## 1. 微服务基础与 Spring Cloud 全景

### 1.1 从单体到微服务

单体应用将所有功能打包在一个进程内，早期开发高效，但随着规模增长暴露出：部署耦合（一处改动全量发布）、技术栈绑定、扩展困难、故障隔离差。微服务把应用拆成一组**围绕业务能力、独立部署、拥有独立数据**的小型服务，代价是引入了分布式系统的固有复杂度：网络不可靠、数据一致性、服务治理、可观测性。

Spring Cloud 不是单个框架，而是**一套微服务基础设施的规范与实现集合**，它把分布式系统常见模式标准化为可插拔组件：

![微服务架构全景](images/13-microservices-overview.png)

| 关注点 | Spring Cloud 生态组件 | 本文对应 |
|---|---|---|
| 服务注册发现 | Eureka / Nacos / Consul / Zookeeper | Nacos + Eureka 对比 |
| 集中配置 | Spring Cloud Config / Nacos Config | Nacos Config |
| API 网关 | Spring Cloud Gateway | Gateway 路由/过滤器/限流 |
| 服务调用 | OpenFeign / RestTemplate | OpenFeign |
| 客户端负载均衡 | Spring Cloud LoadBalancer | LoadBalancer（已取代 Ribbon） |
| 熔断限流 | Resilience4j / Sentinel | 两者对比 + R4j 实测 |
| 分布式事务 | Seata / 消息方案 | AT/TCC/SAGA + 最终一致性 |

### 1.2 一个请求穿过微服务栈的完整路径

```text
客户端
  -> API Gateway（路由匹配 -> 全局过滤器限流/鉴权 -> 路由过滤器改写 -> lb:// 寻址）
  -> Service Consumer（OpenFeign 声明式调用 -> LoadBalancer 选实例）
  -> Service Provider（REST API -> 业务处理 -> 注册心跳上报 Nacos）
       ↕ 横切：Nacos Config 动态配置 / Sentinel-R4j 熔断 / Seata 分布式事务
```

这个链路将在后文逐一用代码和实测输出印证。

---

## 2. 服务注册与发现：Nacos / Eureka 的 CAP 取舍

### 2.1 为什么需要注册中心

微服务实例的网络地址是**动态**的（扩缩容、重启、迁移），硬编码地址不可行。注册中心维护"服务名 → 实例列表"的映射：提供者启动时注册、定期心跳续约；消费者按服务名查询并调用。它解决了服务寻址、健康检查、动态扩缩容感知三个问题。

### 2.2 CAP 定理的精确含义与常见误解

#### 2.2.1 三个字母的严格定义

CAP 定理源于 Eric Brewer 2000 年的猜想，2002 年由 Seth Gilbert 与 Nancy Lynch 给出严格证明（*Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services*）。证明中的定义比日常口语严谨得多：

- **C（Consistency，一致性）**：这里的 C 特指**线性一致性（linearizability）**——"所有节点在同一时刻看到相同的数据，一次读必须返回最近一次写的结果"。注意它比"数据最终一样"要强得多。
- **A（Availability，可用性）**：**每一个非失败节点收到的请求都必须返回一个非错误响应**——不要求正确，但必须响应。"返回 500"在 CAP 的定义里也算"不可用"（因为没给出有意义的响应）。
- **P（Partition tolerance，分区容错）**：**网络发生分区（节点间消息丢失或延迟无限期）时，系统仍能继续运行**。

定理的结论：在**存在网络分区**的前提下，无法同时保证强一致性与可用性——三者最多取其二。

#### 2.2.2 "三选二"是最常见的误读

流行说法"CAP 三选二，随便放弃一个"是**不准确**的，至少有两处误导：

1. **P 不是可选项，而是前提**。分布式系统的节点跑在不同机器上，网络分区迟早发生——这不是"要不要容忍"的选择题。真正的抉择是：**当分区发生时，你选择保 C 还是保 A**。所以更准确的表述是"分区时，在 C 和 A 之间二选一"。
2. **没有分区时，C 和 A 可以同时满足**。CAP 只约束"分区期间"的行为。一个平时既一致又可用的系统完全可能——大多数系统绝大多数时间就处在没有分区的状态。

下面是分区发生时的**具体推演**。假设注册中心有两个节点 N1、N2，中间网络断开，此时一个写请求（服务 A 注册）到达 N1：

| 选择 | N1 的行为 | 结果 | 代价 |
|---|---|---|---|
| **保 C（CP）** | 因无法同步到 N2，拒绝注册或阻塞等待 | N1、N2 数据始终一致 | 分区期间一部分写请求失败 → 服务无法注册、发现不可用 |
| **保 A（AP）** | 接受注册，写入本地，异步往后同步 | 每个节点都能响应请求 | N1 有服务 A、N2 没有 → 不同客户端看到的实例列表不同（短暂不一致） |

**对注册中心这个具体场景，AP 的代价明显更小**：短暂的实例列表不一致，最多导致个别请求打到已下线的实例（重试即可）；而 CP 在分区期间直接拒绝服务注册/查询，会导致大规模调用失败。这就是 Eureka、Nacos（默认）选择 AP 的根本原因。

![CAP 取舍对比](images/14-cap-tradeoff.png)

#### 2.2.3 CAP 没说完的另一半：PACELC

CAP 只讨论"分区时"的取舍，却没回答"系统正常运行时"的取舍。2012 年 Daniel Abadi 提出 **PACELC**：**If there is Partition, choose between Availability and Consistency; Else (正常运行), choose between Latency and Consistency**。

- **分区时**：AP 系统选 A，CP 系统选 C（这就是 CAP）。
- **正常时**：即使没有分区，强一致也需要跨节点协调（如多数派确认），会增加延迟。追求低延迟就要放宽一致性（如异步复制、读本地副本）。

PACELC 解释了为什么像 Nacos 这样"AP 的注册中心"在配置中心场景又要选 CP：不同数据对"一致性 vs 延迟/可用性"的偏好不同。它是对 CAP 的重要补充，也是理解 Nacos 双模设计的钥匙。

> **一句话总结**：CAP 不是一个"系统标签"，而是**分区时对具体数据的取舍策略**。同一个系统对不同数据可以做出不同选择——Nacos 正是如此。

### 2.3 Eureka 如何实现 AP：Peer Replication 与自我保护

理解 Eureka 的 AP，必须看它三个相互配合的机制（均来自 Netflix 官方 Wiki）。

#### 2.3.1 客户端缓存 + 心跳：把可用性做到骨子里

按 Netflix 官方 *Eureka at a glance* 的描述：服务**每 30 秒**发送一次心跳续约；若连续多次无法续约，约 **90 秒**后被从注册表剔除；客户端**每 30 秒**拉取一次注册表。最关键的一句官方表述是：

> "Eureka clients are built to handle the failure of one or more Eureka servers. Since Eureka clients have the registry cache information in them, **they can operate reasonably well, even when all of the eureka servers go down**."

即客户端本地缓存了注册表，**即使所有 Eureka Server 全部宕机，服务间调用仍能基于本地缓存继续**——这正是 AP 可用性在客户端侧的落地：注册中心故障不立即演变成业务故障。

#### 2.3.2 Peer-to-Peer 复制：无主、最终一致

Eureka 集群是**去中心化的对等复制**（*Understanding Eureka Peer to Peer Communication* 官方原文）：

> "all of the operations that is performed on the server is replicated to all of the peer nodes... If an operation fails for some reason, the information is reconciled on the next heartbeat."

- 没有 master/leader，每个节点都可接受读写；注册、续约操作异步复制到所有 peer。
- 复制失败不回滚、不阻塞，靠后续心跳**对账（reconcile）**补齐——这是典型的最终一致。
- 节点启动时从邻居拉取全量注册表；若拉不到会等几分钟让客户端重新注册，期间不提供不完整数据。

官方甚至坦承分区的代价：

> "during the network outages... there is a possibility of **clients having different views of the servers** during that time."

即分区期间不同客户端可能看到不同的服务列表，网络恢复后自动 correcting——这就是 AP 接受短暂不一致的诚实写照。

#### 2.3.3 自我保护模式：一个被普遍误传的机制

这是**最值得澄清**的知识点。中文资料常写"15 分钟内超过 85% 的客户端节点都没有心跳就触发自我保护"——这个说法不准确。Netflix 官方 *Server Self Preservation Mode* 与 Peer-to-Peer 文档的准确表述是：

> "If any time, the renewals falls **below the percent configured** for that value (**below 85% within 15 mins**), the server stops expiring instances to protect the current instance registry information."
>
> "It is when **> 15% of the current registry** is in this later state, that self preservation will be enabled."

正确理解：**当续约率跌破期望值的 85%（即超过 15% 的实例未能按时续约）时**进入自我保护，此时 **Server 停止剔除任何实例**（哪怕确实有实例真的挂了）。触发条件可配 `eureka.renewalPercentThreshold`（默认 0.85），关闭用 `eureka.enableSelfPreservation=false`。

设计意图是保护"网络抖动导致的大规模误摘除"——宁可保留一些已下线实例（调用方快速超时重试即可），也不因误判清空注册表。这又是 AP 取舍的体现。

> ⚠️ 注意区分：是"续约率**低于** 85%"（约 15% 失联），而非"85% 客户端**失联**"。两者含义天差地别——后者要严苛得多。开发环境中为了快速看到实例下线，可临时关闭自我保护；生产环境应保持开启。

### 2.4 Nacos 的双模一致性：AP 与 CP 共存

Nacos 的独特之处是**同一个系统内同时支持 AP 和 CP**，按数据的语义选择不同协议。Nacos 官方技术博客给出了一张清晰的映射（这也是对 PACELC 的实践）：

| 数据/场景 | 一致性模型 | 一致性协议 | 原因 |
|---|---|---|---|
| 临时实例（默认） | AP | Distro（自研，最终一致） | 心跳可自动补偿，优先保证注册发现可用 |
| 持久化实例 | CP | JRaft（Raft 改造） | 数据由服务端直接创建，需跨节点强一致 |
| 配置中心（内置 Derby，无外部 DB） | CP | JRaft | 配置变更需各节点一致，仅便于本地运行 |
| 配置中心（外置 DB） | 偏 AP | 写库后通知各节点拉取 + 读写分离 | 靠 DB 保证一致，用读写分离保可用 |
| 异地多活 | AP | Distro | 跨机房优先可用性 |

#### 2.4.1 Distro：临时实例的 AP 协议

Nacos 官方博客明确："AP 是通过 Nacos 自研的 `Distro` 协议来保证的，CP 是通过 `JRaft` 协议来保证的。" Distro 被官方描述为"集 Gossip + Eureka 协议的优点并加以优化"，其六大机制体现了 AP 的设计哲学：

1. **平等机制**：每个节点平等，都可接受写请求（类似 Eureka 的无主）。
2. **异步复制机制**：写请求先更新本地，开启 **1 秒延迟任务**异步同步给其他节点（最终一致，不阻塞写）。
3. **路由转发机制**：写请求按数据归属路由，不属于自己的转发给负责节点。
4. **本地读机制**：每个节点保存全量数据，读请求直接本地响应——"当脑裂发生时，Nacos 的节点也能**正常返回数据，即使数据可能不一致**，网络恢复后通过健康检查或数据校验达到一致"。
5. **健康检查机制**：各节点只负责自己的客户端，定期检查状态维持最终一致。
6. **新节点同步机制**：新节点启动时向其他节点全量拉取数据，随后定期校验（v1 用 md5 checksum，v2 改用健康检查）。

与 Eureka 一样，分区/脑裂时 Nacos 选择"继续返回可能不一致的数据"——这是 AP 的又一次落地。

#### 2.4.2 JRaft：持久化实例与配置的 CP

- **持久化实例（ephemeral=false）**：不需要客户端心跳，不会被自动摘除，实例宕机只被标记为不健康；作为持久资源需跨节点强一致，故走 JRaft。
- **配置数据（无外部 DB）**：Nacos 节点间内存数据用 JRaft 保持一致。
- 一个 Service 下**不能混用**临时与持久实例（`ephemeral` 是 Service 级语义）。

> 版本提示：Nacos 2.x 注册中心默认为 AP 模式（临时实例），能替代 Eureka 并支持多机房容灾；CP 模式（持久实例）不支持双机房容灾。本文实测的 `ephemeral=True` 即 AP 路径。

### 2.5 Eureka vs Nacos 全面对比与选型

#### 2.5.1 多维度对比

| 维度 | Eureka（Netflix） | Nacos（Alibaba） |
|---|---|---|
| CAP 定位 | 纯 AP | AP + CP 双模（按数据切换） |
| 一致性协议 | Peer-to-Peer 异步复制（final consistency） | Distro（AP）/ JRaft（CP） |
| 架构 | 去中心化对等节点，无角色区分 | 去中心化（Distro）/ Leader-Follower（JRaft） |
| 健康检查 | 客户端心跳（30s 续约 / 90s 剔除） | 临时实例心跳 + 服务端主动探测（HTTP/TCP/MySQL） |
| 分区时行为 | 各节点独立可写，返回可能过时的数据，恢复后对账 | 脑裂时本地读继续返回，恢复后校验补齐 |
| 可用性保护 | 自我保护（续约率 < 85% 停止剔除） | 心跳补偿 + 本地读 + 健康检查 |
| 客户端缓存 | 有（全部 Server 宕机仍可调用） | 有（本地缓存 + 故障转移） |
| 配置中心 | 需配合 Spring Cloud Config / Bus | 内置（注册发现 + 配置二合一） |
| 配置推送 | 客户端轮询 | 长轮询（HTTP）+ UDP 推送（Nacos 2.x 为 gRPC 长连接） |
| 一致性 tunable | 不可调（固定 AP） | 可通过 `ephemeral` 按服务切换 |
| 生态与维护 | Eureka 2.0 已停止开发（官方仓库标注 Discontinued），Spring Cloud Netflix 进入维护模式 | 国内主流，持续活跃，云原生/Dubbo/K8s 生态完整 |
| 适用场景 | 只需注册发现、追求简单、存量系统 | 注册发现 + 配置中心一体，需 AP/CP 灵活切换 |

> 说明：上表"A 有客户端缓存"两类都具备，这是注册中心类组件的普遍设计；真正的差异在"是否提供 CP 选项"和"是否内置配置中心"。

#### 2.5.2 选型决策树

```text
需要注册中心？
├─ 只需服务发现，且已存量使用 Eureka ──────────── 保持 Eureka，无强需求不必迁移
├─ 同时需要配置中心（不想多维护一套 Config） ──── Nacos（二合一）
├─ 需要按服务切换 CP / AP（如部分数据强一致） ── Nacos（ephemeral 可调）
├─ 跨机房 / 异地多活，优先可用性 ──────────────── Nacos AP（Distro）
├─ 需要分布式协调 / 选主 / 分布式锁 ───────────── 不是注册中心的活 → ZooKeeper / etcd（CP）
└─ 新项目、国内生态、长期演进 ─────────────────── 优先 Nacos
```

**核心结论**：注册发现的本质是"在短暂不一致与服务不可用之间选代价"，几乎总是 AP 更划算；Nacos 的价值在于"同一套系统里按数据语义选 AP 或 CP"，而 Eureka 是把 AP 做到极致的专精方案。存量 Eureka 系统若运行稳定，没有强需求不必迁移；新项目更推荐 Nacos。

#### 2.5.3 常见误传纠偏

| 误传 | 准确表述 | 依据 |
|---|---|---|
| "CAP 三选二，可放弃 P" | P 是前提；分区时只在 C/A 间选 | Gilbert-Lynch 证明 |
| "Eureka 85% 客户端无心跳触发保护" | 续约率低于 85%（约 15% 实例失联）触发 | Netflix 官方 Wiki |
| "AP = 完全不保证一致" | AP 保证最终一致，靠心跳/对账收敛 | Eureka / Nacos 官方 |
| "Nacos 只能是 CP 或只能是 AP" | 按实例类型和数据语义双模切换 | Nacos 官方博客 |
| "ZooKeeper 适合做注册中心" | ZK 是 CP， leader 选举期间写被拒绝，注册发现场景代价高 | ZAB 协议语义 |

### 2.6 实测：服务注册发现

`service-provider` 启动两个实例（8081、8087），连同 consumer/gateway/config-client 一起注册。通过 Nacos OpenAPI 查询实例列表（`sc-demo/output/server-full-verification.txt`）：

```text
===== 服务注册发现（Nacos OpenAPI）=====
--- service-provider ---
  实例数= 2
    192.168.1.11 8081 healthy= True ephemeral= True
    192.168.1.11 8087 healthy= True ephemeral= True
--- service-consumer ---
  实例数= 1
    192.168.1.11 8082 healthy= True ephemeral= True
--- api-gateway ---
  实例数= 1
    192.168.1.11 8083 healthy= True ephemeral= True
```

`ephemeral=True` 直接印证了默认临时实例（AP 语义）；两个 provider 实例 healthy，为后续负载均衡轮询提供基础。

配套代码中，服务注册只需引入 starter + 配置 server-addr（`service-provider/src/main/resources/application.yml`）：

```yaml
spring:
  application:
    name: service-provider
  cloud:
    nacos:
      discovery:
        server-addr: ${NACOS_ADDR:127.0.0.1:8848}
        ephemeral: true   # 临时实例 -> AP(Distro)
```


---

## 3. 配置中心：Nacos Config 与动态刷新

### 3.1 为什么需要配置中心

单体应用的配置放在本地文件即可，微服务场景下配置分散在几十上百个实例中，问题被放大：改一个配置要逐台修改/重新发布、环境间配置漂移、敏感配置散落、配置变更无审计。配置中心把配置**集中化、外部化、版本化**，并支持**动态刷新**（不重启应用生效）。

### 3.2 Nacos Config 核心概念

- **dataId**：配置集 ID，默认规则 `${spring.application.name}.${file-extension}`（如 `config-client.yaml`）。
- **group**：配置分组，默认 `DEFAULT_GROUP`。
- **namespace**：命名空间，用于环境隔离（dev/test/prod）或多租户。
- **长轮询**：客户端 hold 住请求约 30 秒，配置变更立即返回，兼顾实时性与连接开销。

![配置动态刷新流程](images/15-config-refresh.png)

### 3.3 Spring Cloud 2022+ 的配置加载方式变更

**重要版本坑**：Spring Cloud 2022 之前用 `bootstrap.yml` + `spring-cloud-starter-bootstrap` 加载配置中心；2022+ 默认禁用 bootstrap 上下文，推荐用 `spring.config.import`：

```yaml
# config-client/src/main/resources/application.yml
spring:
  application:
    name: config-client
  cloud:
    nacos:
      server-addr: ${NACOS_ADDR:127.0.0.1:8848}
      config:
        file-extension: yaml
        group: DEFAULT_GROUP
  config:
    import:
      # optional: 前缀表示 Nacos 不可达时仍能启动（用本地默认值）
      - optional:nacos:${spring.application.name}.yaml?group=DEFAULT_GROUP
```

- `optional:` 让应用在 Nacos 不可达时用本地兜底配置启动（适合开发）；生产建议去掉 `optional:` 或设置 `spring.cloud.nacos.config.fail-fast=true`，避免"静默使用旧配置"导致行为漂移。
- 本文代码中保留了本地 `app.config.*` 兜底值，正是为了演示降级行为。

### 3.4 动态刷新的两种客户端写法

```java
// 写法一：@RefreshScope + @Value（对 Bean 整体刷新，Bean 在配置变更时被销毁重建）
@SpringBootApplication
@RestController
@RefreshScope
public class ConfigClientApplication {
    @Value("${app.config.message:default-message}")
    private String message;

    @GetMapping("/config")
    public String config() { return "message=" + message; }
}

// 写法二：@ConfigurationProperties（类型安全绑定，推荐用于成组配置）
@ConfigurationProperties(prefix = "app.config")
public class AppConfigProperties {
    private String message;
    private String version;
    private boolean featureEnabled;
    // getter/setter...
}
```

> 注意：`@RefreshScope` 作用于 `@Value` 注入；`@ConfigurationProperties` Bean 则由 Nacos 的 `RefreshEventListener` 自动更新。不要在同一个 Bean 上混用导致刷新语义混乱。

### 3.5 实测：配置热更新（服务不重启）

操作流程：读取初始值 → 通过 Nacos OpenAPI 发布新配置 → 等待长轮询推送 → 再次读取。完整输出见 `sc-demo/output/server-config-refresh.txt`：

```text
[刷新前] Nacos 上尚无 config-client.yaml，读取本地兜底配置：
  message=default-message-from-local, version=1, featureEnabled=false

[发布配置] 通过 OpenAPI 写入 config-client.yaml（message/version/feature.enabled）

[刷新后]（服务进程未重启）
  message=hello-from-nacos-dynamic, version=2, featureEnabled=true
```

三个配置值全部热更新，**服务进程 PID 未变化**——这就是 `@RefreshScope` + Nacos 长轮询的直接证据。

---

## 4. API 网关：Spring Cloud Gateway

### 4.1 网关的职责

网关是微服务集群的**统一入口**，横切处理：路由转发（按路径/Host/Header 匹配）、鉴权、限流、熔断、日志、跨域、协议转换。Spring Cloud Gateway 基于 **Spring WebFlux + Reactor Netty** 构建，是响应式、非阻塞的，取代了基于 Servlet 阻塞模型的 Zuul 1.x。

### 4.2 核心三要素

- **Route（路由）**：`id + uri + predicates + filters`。`uri` 为 `lb://service-name` 时，表示从注册中心按服务名负载均衡寻址。
- **Predicate（断言）**：`Path` / `Method` / `Header` / `Host` / `Query` 等，决定请求是否匹配该路由。
- **Filter（过滤器）**：`GlobalFilter`（全局）与 `GatewayFilter`（路由级）；按 `Ordered.getOrder()` 决定执行顺序，分 pre/post 两阶段。

![Gateway 过滤器链](images/16-gateway-chain.png)

### 4.3 路由声明：Java DSL 与 yml 两种方式

`gateway/src/main/java/com/example/gateway/GatewayApplication.java` 用 Java DSL 声明路由：

```java
@Bean
public RouteLocator customRouteLocator(RouteLocatorBuilder builder) {
    return builder.routes()
        .route("provider_route", r -> r
            .path("/provider/**")
            .filters(f -> f
                .stripPrefix(1)                              // 去掉 /provider 前缀
                .addRequestHeader("X-Gateway", "spring-cloud-gateway")
                .rewritePath("/(?<segment>.*)", "/api/${segment}")) // /hello -> /api/hello
            .uri("lb://service-provider"))                   // 负载均衡到 provider
        .build();
}
```

等价的 yml 写法：

```yaml
spring:
  cloud:
    gateway:
      routes:
        - id: provider_route
          uri: lb://service-provider
          predicates:
            - Path=/provider/**
          filters:
            - StripPrefix=1
            - AddRequestHeader=X-Gateway, spring-cloud-gateway
```

### 4.4 自定义全局过滤器实现限流

`RateLimitGlobalFilter.java` 演示了 GlobalFilter 的核心契约——实现 `GlobalFilter + Ordered`，返回 `Mono<Void>` 响应式链：

```java
@Component
public class RateLimitGlobalFilter implements GlobalFilter, Ordered {
    private static final long WINDOW_MS = 10_000;
    private static final int MAX_REQUESTS = 20;
    private final Map<String, Window> counters = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String key = exchange.getRequest().getURI().getPath();  // 教学简化：按路径限流
        // ... 固定窗口计数 ...
        if (w.count > MAX_REQUESTS) {
            exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS); // 429
            return exchange.getResponse().setComplete();
        }
        return chain.filter(exchange);
    }

    @Override public int getOrder() { return -100; }  // 在路由过滤前执行
}
```

> 这是**教学用固定窗口计数器**。生产应使用 Redis + Lua 滑动窗口（支持分布式），或接入 Sentinel 网关流控（支持热点参数、集群流控）。

### 4.5 一个真实的版本坑：Gateway 需要显式引入 LoadBalancer

**实测发现**：Spring Cloud 2023.x 中，`spring-cloud-starter-gateway` **不再默认包含**负载均衡客户端。仅引入 Gateway starter 时，配置 `lb://` 路由会返回 **503 Service Unavailable**。必须显式添加：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-loadbalancer</artifactId>
</dependency>
```

本文首次验证就复现了这个 503，补上依赖后恢复 200——这是日志无异常但网关 503 的典型排查场景。

### 4.6 实测：lb:// 路由 + 轮询 + 限流

输出见 `sc-demo/output/server-full-verification.txt`：

```text
===== Gateway lb:// 路由 + 轮询 =====
  #1: {"data":"Hello, ViaGateway!","servedBy":"192.168.1.11:8087"}
  #2: {"data":"Hello, ViaGateway!","servedBy":"192.168.1.11:8081"}
  #3: {"data":"Hello, ViaGateway!","servedBy":"192.168.1.11:8087"}
  #4: {"data":"Hello, ViaGateway!","servedBy":"192.168.1.11:8081"}
--- 限流响应头 ---
HTTP/1.1 200 OK
X-RateLimit-Remaining: 15
```

请求 `/provider/hello` 经 stripPrefix + rewritePath 改写后被路由到 `lb://service-provider`，并观察到在 8087/8081 两实例间轮询——证明 Gateway 的负载均衡寻址真实生效。此前用静态路由的限流测试（`server-gateway-and-env.txt`）连续 25 次请求，状态码序列为 19 个 `200` + 6 个 `429`，触发阈值后返回 `X-RateLimit: exceeded`。

---

## 5. 服务调用：OpenFeign 与负载均衡

### 5.1 从 Ribbon 到 Spring Cloud LoadBalancer

Netflix Ribbon 已停止演进并从 Spring Cloud 2020.0 起移除，**Spring Cloud LoadBalancer 是官方替代者**。它提供 `BlockingLoadBalancerClient`（阻塞式，适配 RestTemplate/OpenFeign）与 `ReactiveLoadBalancerClient`（响应式，适配 WebClient），默认负载均衡算法是**轮询（RoundRobin）**。

### 5.2 OpenFeign：接口即客户端

OpenFeign 把 HTTP 调用抽象为声明式接口：定义接口 + 注解，Spring 在运行时生成代理实现，自动完成服务发现、负载均衡、请求构造与响应解码。`service-consumer` 中：

```java
@SpringBootApplication
@EnableFeignClients
@RestController
public class ConsumerApplication {
    /** name 指向注册中心的 serviceId；LoadBalancer 自动做实例选择 */
    @FeignClient(name = "service-provider")
    public interface ProviderClient {
        @GetMapping("/api/hello")
        ApiResponse<String> hello(@RequestParam("name") String name);

        @GetMapping("/api/slow")
        ApiResponse<String> slow(@RequestParam("ms") int ms);
    }

    private final ProviderClient providerClient;

    @GetMapping("/hello")
    public ApiResponse<String> hello(@RequestParam(defaultValue = "Feign") String name) {
        ApiResponse<String> resp = providerClient.hello(name);
        return ApiResponse.ok(resp.data(), "consumer-via-feign -> " + resp.servedBy());
    }
}
```

超时配置（避免下游卡住拖垮调用方）：

```yaml
spring.cloud.openfeign.client.config:
  default:
    connect-timeout: 2000   # 连接超时 2s
    read-timeout: 3000      # 读取超时 3s
```

![Feign + LoadBalancer](images/17-feign-loadbalancer.png)

### 5.3 实测：Feign 调用的轮询证据

连续 8 次通过 consumer 调用 provider，观察 `servedBy` 字段（`server-full-verification.txt`）：

```text
  #1: servedBy=consumer-via-feign -> 192.168.1.11:8081
  #2: servedBy=consumer-via-feign -> 192.168.1.11:8087
  #3: servedBy=consumer-via-feign -> 192.168.1.11:8081
  #4: servedBy=consumer-via-feign -> 192.168.1.11:8087
  ...（严格交替）
--- LoadBalancer choose ---
{"allInstances":["192.168.1.11:8081","192.168.1.11:8087"],"chosen":"192.168.1.11:8081"}
```

严格交替的 8081/8087 是 LoadBalancer 默认轮询策略的直接证据。若需其他策略，可实现 `ReactiveLoadBalancer<ServiceInstance>` 并注入；若需区域优先，可用 `SameZonePreference` 等内置规则。

> **排障提示**：Feign 报 `Load balancer does not contain an instance for the service XXX` 时，按三层排查：① 服务是否注册成功（Nacos 控制台/OpenAPI）；② 消费端是否引入 `spring-cloud-starter-loadbalancer`；③ 服务名拼写与 namespace/group 是否一致。


---

## 6. 熔断与限流：Sentinel / Resilience4j

### 6.1 为什么需要熔断限流

微服务中下游故障会沿调用链**雪崩**（一个慢服务拖垮所有上游）。两种防护：

- **限流**：限制单位时间内的请求数/并发数，保护自身不被流量冲垮。
- **熔断**：下游失败率过高时，暂时切断调用直接返回降级结果，给下游恢复时间；恢复后再试探性放行。

### 6.2 Sentinel 与 Resilience4j 对比

| 维度 | Sentinel | Resilience4j |
|---|---|---|
| 形态 | 流量治理框架 + 控制台 | 轻量级函数式库 |
| 规则管理 | 控制台动态配置（推模式），支持热更新 | 代码/配置文件声明 |
| 核心能力 | 限流、熔断、热点参数、系统负载保护、集群流控 | 熔断、限流、重试、隔板、缓存、TimeLimiter |
| 侵入性 | 注解 + 资源埋点 | 注解 / 装饰器 API，函数式无状态耦合 |
| 可观测 | 控制台实时监控、规则推送 | Micrometer 指标 + Actuator |
| 适用 | 需要统一控制台治理、复杂流量场景 | 微服务内嵌、追求轻量与函数式风格 |

**选型**：国内生态、需要控制台统一治理和集群流控 → Sentinel；Spring Boot 3 项目、偏好代码声明式与轻量 → Resilience4j。本文示例用 Resilience4j（纯代码可独立验证），Sentinel 规则配置在后文给出对照。

### 6.3 熔断器状态机

![熔断器状态机](images/18-circuit-breaker.png)

熔断器的三态转换是两者共通的核心模型：

- **CLOSED（关闭）**：正常放行，统计窗口内的失败率。
- **OPEN（打开）**：失败率超阈值后熔断，调用直接走降级，不再访问下游。
- **HALF_OPEN（半开）**：OPEN 持续 `waitDuration` 后，放少量探测请求；成功则回 CLOSED，失败则回 OPEN。

### 6.4 Resilience4j 注解式示例

`resilience4j-demo` 模块用三个注解演示：`@CircuitBreaker`（熔断）、`@Retry`（重试）、`@RateLimiter`（限流）：

```java
@GetMapping("/flaky")
@CircuitBreaker(name = "backendA", fallbackMethod = "flakyFallback")
@Retry(name = "backendA")
public String flaky(@RequestParam(defaultValue = "true") boolean fail) {
    if (fail) throw new IllegalStateException("模拟下游失败");
    return "成功";
}

public String flakyFallback(boolean fail, Throwable t) {
    return "FALLBACK: 下游不可用 (" + t.getClass().getSimpleName() + ")";
}
```

配置（`application.yml`）：

```yaml
resilience4j:
  circuitbreaker:
    instances:
      backendA:
        slidingWindowSize: 10               # 统计窗口 10 次
        minimumNumberOfCalls: 5             # 至少 5 次才开始统计
        failureRateThreshold: 50            # 失败率 50% 打开
        waitDurationInOpenState: 10s        # OPEN 持续 10s
        permittedNumberOfCallsInHalfOpenState: 3
        automaticTransitionFromOpenToHalfOpenEnabled: true
  retry:
    instances:
      backendA:
        maxAttempts: 3
        waitDuration: 200ms
  ratelimiter:
    instances:
      backendA:
        limitForPeriod: 5                   # 每 10s 允许 5 次
        limitRefreshPeriod: 10s
        timeoutDuration: 0                  # 超限立即降级
```

### 6.5 实测：熔断与限流的状态转换证据

输出见 `sc-demo/output/server-resilience4j.txt`：

```text
=== 熔断验证：连续调用失败接口 ===
  #1: FALLBACK: ... (IllegalStateException)     <- 业务失败
  #2: FALLBACK: ... (IllegalStateException)
  #3: FALLBACK: ... (IllegalStateException)
  #4: FALLBACK: ... (CallNotPermittedException) <- 熔断已打开！
  #5: FALLBACK: ... (CallNotPermittedException)
=== 熔断后即使成功请求也被降级 ===
  FALLBACK: ... (CallNotPermittedException)      <- HALF_OPEN 前不放行

=== 限流验证：连续 8 次（阈值 5/10s）===
  #1~#5: 限流器内：请求被放行
  #6: FALLBACK: 请求过于频繁 (RequestNotPermitted)
  #7: FALLBACK: 请求过于频繁 (RequestNotPermitted)
  #8: FALLBACK: 请求过于频繁 (RequestNotPermitted)
```

**关键证据**：异常类型从 `IllegalStateException`（业务失败）**转变为** `CallNotPermittedException`（熔断器拒绝）——这是 CLOSED → OPEN 状态转换的直接标志；限流在第 6 次触发 `RequestNotPermitted`，与配置阈值精确吻合。

> 说明：失败计数在滑动窗口内累积，因此触发熔断的具体调用序号会因前序测试残留而不同（本次第 4 次，另一轮第 6 次），这是正常现象。

### 6.6 Sentinel 规则配置对照

Sentinel 通过控制台或代码定义规则，示例（代码方式）：

```java
// 流控规则：resource 资源名，QPS 阈值 5
FlowRule rule = new FlowRule("apiResource")
    .setCount(5)
    .setGrade(RuleConstant.FLOW_GRADE_QPS);
FlowRuleManager.loadRules(List.of(rule));

// 降级规则：慢调用比例超过阈值时熔断
DegradeRule degrade = new DegradeRule("apiResource")
    .setGrade(CircuitBreakerStrategy.SLOW_REQUEST_RATIO.getType())
    .setCount(500)              // 慢调用临界 RT 500ms
    .setTimeWindow(10)          // 熔断时长 10s
    .setSlowRatioThreshold(0.5)
    .setMinimumRequestCount(5);
DegradeRuleManager.loadRules(List.of(degrade));

@SentinelResource(value = "apiResource", blockHandler = "handleBlock", fallback = "handleFallback")
public String callDownstream() { ... }
```

Sentinel 的规则可在控制台实时修改并推送到客户端（无需重启），这是它相对 Resilience4j 的核心优势。

---

## 7. 分布式事务：Seata 与最终一致性

### 7.1 分布式事务的难点

单体应用用本地事务（ACID）即可保证一致性；微服务拆库后，一个业务操作跨多个服务/数据库，本地事务无能为力。CAP 定理告诉我们：在分区容错前提下，强一致（CP）与可用（AP）不可兼得，于是衍生出两类方案：**强一致性协议（XA/Seata AT/TCC）** 与 **最终一致性（消息驱动）**。

### 7.2 Seata 的三种模式

Seata 有三种角色：**TC（Transaction Coordinator，事务协调器）**、**TM（Transaction Manager，开启/提交/回滚全局事务）**、**RM（Resource Manager，管理分支事务）**。

![Seata AT 模式](images/19-seata-at.png)

#### AT 模式（Automatic Transaction）

对业务**侵入最低**的模式，一个 `@GlobalTransactional` 覆盖多个分支：

```java
@GetMapping("/at/order")
@GlobalTransactional(name = "at-create-order", rollbackFor = Exception.class)
public Map<String, Object> atOrder(@RequestParam boolean simulateFailure) {
    createOrder();     // 分支1：本地事务提交
    deductStock();     // 分支2：本地事务提交
    if (simulateFailure) throw new RuntimeException("触发全局回滚");
    return Map.of("status", "COMMITTED");
}
```

原理（两阶段）：

- **一阶段**：解析 SQL → 查询前镜像 → 执行业务 SQL → 查询后镜像 → 生成 `undo_log` → **业务数据与 undo_log 在同一本地事务提交** → 释放本地锁 → 向 TC 报告分支完成。
- **二阶段提交**：TC 驱动全局提交，异步删除 undo_log（极低开销）。
- **二阶段回滚**：TC 驱动全局回滚，按 undo_log 生成**反向 SQL** 补偿（如 INSERT 的补偿是 DELETE）。

前提：参与事务的表必须有主键；默认全局锁可能造成热点竞争；默认读隔离级别是读未提交，需读已提交时用 `SELECT FOR UPDATE`。

#### TCC 模式（Try-Confirm-Cancel）

**强一致、业务侵入高**：每个服务实现三个方法——Try（预留资源）、Confirm（确认提交）、Cancel（释放预留）。适合资金、交易等核心链路。

```java
@TwoPhaseBusinessAction(name = "deductStock", commitMethod = "confirm", rollbackMethod = "cancel")
public boolean tryDeduct(BusinessActionContext ctx, int amount) { /* 冻结库存 */ }

public boolean confirm(BusinessActionContext ctx) { /* 确认扣减 */ }
public boolean cancel(BusinessActionContext ctx)  { /* 释放预留 */ }
```

TCC 无全局锁，一阶段 try 就完成资源预留，二阶段只做确认/取消，**热点性能优于 AT**，但要求业务代码自己实现三个阶段的幂等与空回滚、悬挂处理。

#### SAGA 模式

**长事务**方案：为每个正向操作定义补偿操作，执行失败时按逆序执行补偿。适合跨组织、长流程（如旅行预订：订机票→订酒店→租车，任一步失败则逆向取消）。与 TCC 区别：SAGA **无 Try 阶段**，直接执行正向操作，失败靠补偿。

![三种事务模式对比](images/20-tx-modes.png)

### 7.3 实测：AT / TCC / SAGA 的分支行为

`seata-demo` 用内存状态模拟三种模式的分支过程（无需真实 DB/TC 即可观察语义）。输出见 `sc-demo/output/server-seata-modes.txt`：

```text
AT 模式（正常提交）:     {"orderId":2,"status":"COMMITTED","mode":"AT"}
TCC 模式 Confirm:        {"mode":"TCC","status":"CONFIRMED"}
TCC 模式 Cancel:         {"mode":"TCC","status":"CANCELLED"}
SAGA 模式（正常）:        {"mode":"SAGA","status":"DONE"}
SAGA 模式（失败补偿）:    {"mode":"SAGA","status":"COMPENSATED"}

=== 服务端分支事务日志 ===
[TCC] Try: 冻结库存、预留订单
[TCC] Confirm: 确认扣减
[TCC] Try: 冻结库存、预留订单
[TCC] Cancel: 释放预留
[SAGA] Step1: 创建订单
[SAGA] Step2: 扣减库存
[SAGA] Step3 失败 -> 开始补偿
[SAGA] 补偿: 退还库存        <- 逆序补偿
[SAGA] 补偿: 取消订单
```

日志清晰展示了 TCC 的 Try→Confirm/Cancel 双向分支，以及 SAGA 在 Step3 失败后**按逆序**（先退库存、再取消订单）执行补偿的完整过程。

> 验证边界：本示例用内存模拟分支事务语义，未接入真实 Seata TC + 数据库，因此没有真实的 undo_log/全局锁行为。生产接入需部署 seata-server、配置 `seata.tx-service-group`、为每个微服务引入 `DataSourceProxy`，并用 `AT` 模式的 undo_log 表。

### 7.4 最终一致性：本地消息表与事务消息

不是所有场景都需要 Seata。对可容忍延迟的异步场景，**消息驱动的最终一致性**更轻量、吞吐更高。

![最终一致性方案](images/21-eventual-consistency.png)

#### 方案一：本地消息表

1. 业务数据与"待发送消息"记录在**同一本地事务**中提交（保证原子性）。
2. 后台任务扫描未发送的消息投递 MQ。
3. 消费方**幂等**处理，失败有限重试。
4. 投递成功后标记消息已发送。

优点：实现简单、无中间件特殊要求；缺点：消息表与业务库耦合、需定时扫描。

#### 方案二：RocketMQ 事务消息（半消息机制）

1. 发送**半消息**（Half Message，对消费者不可见）。
2. 执行本地事务。
3. 根据本地事务结果 commit（投递）或 rollback（丢弃）半消息。
4. MQ 定期**回查**本地事务状态（兜底应对本地事务结果丢失）。

优点：不侵入业务库、可靠投递；缺点：依赖支持事务消息的 MQ（RocketMQ），需实现回查接口。

#### 生产必做的四件事

- **幂等**：消费端按唯一业务 ID 去重（数据库唯一索引 / Redis SETNX），防止重复投递导致重复处理。
- **重试与死信**：有限退避重试，超限进死信队列人工介入，**禁止无限重试**。
- **可观测**：消息积压、消费延迟、失败率纳入监控告警。
- **对账兜底**：定时对账任务修复状态漂移——消息方案不是银弹。

### 7.5 模式选型速查

| 场景 | 推荐方案 | 理由 |
|---|---|---|
| 关系型 DB、追求低侵入、可接受最终一致 | Seata AT | 一个注解覆盖，undo_log 自动补偿 |
| 资金/交易等核心强一致链路 | Seata TCC | 强一致、无全局锁、热点性能好 |
| 跨组织长流程（旅行/审批） | SAGA | 无 Try 阶段，正向+补偿契合长流程 |
| 异步解耦、可容忍秒级延迟 | 本地消息表 / 事务消息 | 轻量、高吞吐、易扩展 |
| 跨多个异构系统且无法改造 | 可靠事件 + 对账 | 最低侵入，靠最终一致收敛 |

---

## 8. 生产实践总结与选型速查

### 8.1 核心结论

1. **注册发现**：CAP 取舍的本质是"分区时在短暂不一致与服务不可用之间选代价"，且 P 是前提、真正的抉择只在 C/A 之间（PACELC 进一步指出正常运行时还要权衡延迟与一致性）。Eureka 把纯 AP 做到极致——无主 Peer 复制、客户端缓存、自我保护；Nacos 则在同一系统内按数据语义双模切换——临时实例走 AP（Distro），持久实例与无 DB 配置走 CP（JRaft），是更灵活的选择。详见第 2 章。
2. **配置中心**：Spring Cloud 2022+ 用 `spring.config.import` 替代 bootstrap；生产务必配置 fail-fast，避免静默使用旧配置。
3. **网关**：Gateway 是响应式入口；Spring Cloud 2023.x 中 `lb://` 路由需显式引入 `spring-cloud-starter-loadbalancer`（实测 503 坑）。
4. **服务调用**：OpenFeign + LoadBalancer 是现代声明式调用的标准组合，Ribbon 已退出历史舞台。
5. **熔断限流**：Sentinel 强在控制台治理与复杂流量，Resilience4j 强在轻量函数式；熔断状态机两者共通。
6. **分布式事务**：能最终一致就不强求 XA；AT 求低侵入、TCC 求强一致、SAGA 求长流程、消息求异步解耦。

### 8.2 高频坑速查

| 坑 | 现象 | 规避 |
|---|---|---|
| Boot/Cloud 版本不匹配 | 启动失败/类缺失 | 严格按官方兼容矩阵选版 |
| Gateway 缺 LoadBalancer 依赖 | `lb://` 路由 503 | 显式引入 starter-loadbalancer |
| bootstrap.yml 不生效 | 配置中心未加载 | 用 `spring.config.import` |
| Nacos 配置未刷新 | 值不更新 | 检查 @RefreshScope / @ConfigurationProperties、长轮询 |
| Feign 找不到实例 | 503 "does not contain an instance" | 查注册、依赖、服务名/namespace |
| 熔断后仍访问下游 | 状态未转换 | 检查阈值配置与滑动窗口 |
| ThreadLocal 传递丢失 | Feign 链路上下文缺失 | 用 RequestInterceptor 透传 header |
| 无限重试放大故障 | 下游雪崩 | 有限退避 + 熔断 + 死信队列 |

### 8.3 验证边界声明

- 服务注册发现、配置刷新、网关路由/限流、Feign 负载均衡、Resilience4j 熔断限流、Seata 三种模式的分支语义——均在测试服务器真实运行验证。
- Seata 部分用**内存模拟**分支事务语义，未部署真实 TC + DB；Sentinel 部分为规则配置示例（本文熔断实测用 Resilience4j）。
- 服务器 8080 端口被现有服务占用，本文所有示例服务使用 8081–8087 独立端口，未影响现有服务。

---

## 附录：源码、验证输出与可靠来源

### A. 工程结构

```text
sc-demo/
├── pom.xml                          # 父 POM：Boot 3.2.12 + Cloud 2023.0.6 + Alibaba 2023.0.1.3
├── common/                          # 公共 DTO（ApiResponse）
├── service-provider/                # 服务提供者：Nacos 注册 + REST API（hello/slow/services）
├── service-consumer/                # 服务消费者：OpenFeign + LoadBalancer
├── gateway/                         # API 网关：Java DSL 路由 + 限流 GlobalFilter
├── config-client/                   # 配置中心客户端：Nacos Config 动态刷新
├── resilience4j-demo/               # 熔断/限流/重试
├── seata-demo/                      # Seata AT/TCC/SAGA 语义演示
└── output/                          # 测试服务器真实运行输出
```

### B. 服务器验证输出清单

| 文件 | 内容 |
|---|---|
| `server-full-verification.txt` | 服务注册发现、Feign 轮询、Gateway 路由/限流、配置值的完整采集 |
| `server-config-refresh.txt` | 配置热更新前后对比（本地默认 → Nacos 动态值） |
| `server-resilience4j.txt` | 熔断状态转换（IllegalStateException → CallNotPermittedException）与限流降级 |
| `server-seata-modes.txt` | AT/TCC/SAGA 三模式响应与补偿日志 |
| `server-gateway-and-env.txt` | 环境信息、编译产物、网关静态路由限流状态码序列 |

### C. 复现命令

```bash
# 一、编译（服务器已装 Maven 3.9.9 + JDK 21）
export JAVA_HOME=/opt/jdk/jdk-21.0.2
cd /opt/sc-demo && /opt/maven/bin/mvn -q -DskipTests clean package

# 二、启动 Nacos（standalone，内置 Derby）
java -Xmx512m -Dnacos.standalone=true -jar /opt/nacos/target/nacos-server.jar

# 三、启动各服务（端口见注释，避免服务器 8080 上已有服务）
java -jar service-provider/target/service-provider-1.0.0.jar --SERVER_PORT=8081  # 实例1
java -jar service-provider/target/service-provider-1.0.0.jar --SERVER_PORT=8087  # 实例2
java -jar service-consumer/target/service-consumer-1.0.0.jar --SERVER_PORT=8082
java -jar gateway/target/gateway-1.0.0.jar --SERVER_PORT=8083
java -jar config-client/target/config-client-1.0.0.jar --SERVER_PORT=8084
java -jar resilience4j-demo/target/resilience4j-demo-1.0.0.jar --SERVER_PORT=8085
java -jar seata-demo/target/seata-demo-1.0.0.jar --SERVER_PORT=8086

# 四、验证
curl 'http://127.0.0.1:8082/consumer/hello?name=LB'          # Feign 轮询（观察 servedBy）
curl 'http://127.0.0.1:8083/provider/hello?name=GW'           # Gateway lb:// 路由
curl -X POST 'http://127.0.0.1:8848/nacos/v1/cs/configs' \
  -d 'dataId=config-client.yaml' -d 'group=DEFAULT_GROUP' \
  --data-urlencode 'content=app:
  config:
    message: changed
    version: "3"
    feature:
      enabled: true'
curl 'http://127.0.0.1:8084/config'                            # 观察配置热更新
curl 'http://127.0.0.1:8085/flaky?fail=true'                   # 熔断降级
curl 'http://127.0.0.1:8086/saga/order?failAtStep3=true'       # SAGA 补偿
```

### D. 可靠来源

1. **Spring Cloud 官方文档 / 版本兼容矩阵**：https://spring.io/projects/spring-cloud — Release Train 与 Spring Boot 版本映射。
2. **Spring Cloud Alibaba 版本说明**：https://github.com/alibaba/spring-cloud-alibaba/wiki/版本说明 — Alibaba 版本与 Nacos/Sentinel/Seata 组件版本对应关系。
3. **Nacos 官方文档**：https://nacos.io/docs/latest/what-is-nacos/ — 服务发现与配置管理定位；https://nacos.io/blog/nacos-distro-mechanism — Distro(AP)/JRaft(CP) 协议说明（本文 2.4 节 Distro 六大机制、1s 异步复制、脑裂本地读、配置中心 CP/AP 判定均据此，访问核验于 2026-12）。
4. **Netflix Eureka 官方 Wiki**：https://github.com/Netflix/eureka/wiki/Eureka-at-a-glance — 30s 心跳/90s 剔除/客户端缓存；https://github.com/Netflix/eureka/wiki/Understanding-Eureka-Peer-to-Peer-Communication — Peer 复制与"clients having different views"；https://github.com/Netflix/eureka/wiki/server-self-preservation-mode — 自我保护阈值定义（本文 2.3 节纠错依据）。
5. **CAP 定理原始论文**：Gilbert & Lynch, *Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services* (2002) — C/A/P 严格定义；PACELC 见 Daniel Abadi, *Consistency Tradeoffs in Modern Distributed Database System Design* (2012)（本文 2.2 节理论依据）。
6. **Spring Cloud Gateway 官方文档**：https://docs.spring.io/spring-cloud-gateway/reference/ — Route/Predicate/Filter 语义。
7. **Spring Cloud OpenFeign 官方文档**：https://docs.spring.io/spring-cloud-openfeign/reference/ — 声明式客户端与配置。
8. **Resilience4j 官方文档**：https://resilience4j.readme.io/docs/circuitbreaker — 熔断状态机与参数语义。
9. **Seata 官方文档**：https://seata.apache.org/zh-cn/docs/overview/what-is-seata/ — AT/TCC/SAGA 模式原理。
10. **Maven Central**：各组件版本可用性核验（https://repo.maven.apache.org/maven2/）。

> 说明：版本号、API 状态等易变化事实按本文核验时（2026-11/12）的官方文档标注；升级到更新版本时请以对应版本文档重新核验。
