# Java RPC 与通信深度实践

配套技术博客《Java RPC 与通信深度实践：手写 Netty、gRPC、OpenFeign 与 RMI 全解析》的完整可运行代码。

> 📖 **完整博客**：[docs/RPC深度实践.md](docs/RPC深度实践.md)（HTML 版：[docs/RPC深度实践.html](docs/RPC深度实践.html)）

所有代码均在 **麒麟 V10 + JDK 21 + Maven 3.9.9** 环境编译、测试、运行验证通过。

## 技术栈

| 组件 | 版本 |
|---|---|
| JDK | 21.0.2 |
| Netty | 4.1.115.Final |
| gRPC | 1.68.1 |
| Protobuf | 3.25.5 |
| Jackson | 2.15.4 |
| Spring Boot | 3.2.5 |
| Spring Cloud (OpenFeign) | 2023.0.1 (OpenFeign 4.1.1) |
| JUnit | 5.11.4 |

## 模块结构

```
java-demo-rpc/
├── rpc-common/   协议帧（RpcProtocol）、序列化器（JDK/JSON/Protobuf）、编解码器、压缩
├── rpc-core/     Netty 服务端/客户端、连接池、心跳、超时重试、注册中心、负载均衡
├── rpc-grpc/     gRPC 四种通信模式、拦截器、健康检查、反射、TLS/mTLS
├── rpc-app/      业务接口与实现、启动入口、端到端测试
├── rpc-feign/    OpenFeign 声明式客户端：超时、幂等重试、traceId、ErrorDecoder、HC5 连接池
├── rpc-rmi/      JDK 原生 RMI：Remote 接口、Registry、Stub、序列化、异常传播、分布式回调
└── docs/         深度技术博客（Markdown + HTML）
```

## 核心特性

### 手写 RPC 框架（rpc-common + rpc-core）

- 自定义二进制协议：魔数 + 版本 + 消息类型 + 序列化类型 + 压缩 + 请求ID + 长度
- 基于 `LengthFieldBasedFrameDecoder` 的粘包拆包处理
- 三种可插拔序列化：JDK / Jackson JSON / Protobuf
- Netty 主从 Reactor + 独立业务线程池（有界队列 + 过载保护）
- 长连接复用 + 请求ID 全双工关联 + 超时清理 + 迟到响应丢弃
- 心跳保活（IdleStateHandler）
- 服务注册发现（带 TTL 租约的内存实现）+ 轮询/一致性哈希负载均衡
- 幂等方法才重试 + 退避 + 换实例

### gRPC 示例（rpc-grpc）

- 四种通信模式：Unary / Server Streaming / Client Streaming / Bidirectional Streaming
- 客户端元数据拦截器（traceId/requestId）+ 服务端耗时统计拦截器
- Deadline 超时与错误码传播
- 健康检查 + ProtoReflectionService（grpcurl 可用）
- **TLS / mTLS**：openssl 证书生成脚本（CA + SAN + PKCS#8）、单向 TLS、双向认证、两组负向验证

### OpenFeign 示例（rpc-feign）

- 一个 `@FeignClient` 接口 + Spring MVC 注解即可完成远程调用（JDK 动态代理）
- 超时配置（连接 2s / 读取 1s）+ 只对 GET 重试的 `SafeRetryer`
- `RequestInterceptor` 注入 traceId，服务端日志验证透传
- 自定义 `ErrorDecoder`：404 → 业务异常，5xx → 远端服务异常
- Apache HttpClient 5 连接池替换默认 HttpURLConnection
- 真实 HTTP 集成测试 + 跨进程双 JVM 演示

### Java RMI 示例（rpc-rmi，零第三方依赖）

- Remote 接口 + `Serializable` DTO（`serialVersionUID`）+ `UnicastRemoteObject` 导出对象
- Registry 注册发现（端口 11999）+ Stub 跨进程调用
- `RemoteException` 异常跨网络传播（客户端收到 `ServerException` 及嵌套异常）
- **分布式回调**：客户端导出回调对象，服务端持有 Stub 反向调用客户端
- 集成测试 + 双 JVM 跨进程演示，展示"分布式对象"范式及其局限

## 快速开始

### 1. 环境要求

JDK 21+，Maven 3.9+，需要能访问 Maven 中央仓库（下载 gRPC/Protobuf/Spring 依赖）。
gRPC TLS 演示额外需要 openssl（已验证 1.1.1f）。

### 2. 编译与测试

```bash
mvn clean test
```

预期：20 个测试全部通过（`Failures: 0, Errors: 0`）：FrameCodecTest 3 + SerializerTest 6 + GrpcEndToEndTest 5 + RpcEndToEndTest 4 + FeignIntegrationTest 1 + RmiIntegrationTest 1。

### 3. 跨进程手写 RPC 演示

```bash
# 先安装到本地仓库
mvn -DskipTests install

# 生成 classpath
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt -pl rpc-app
CP="rpc-app/target/classes:$(cat /tmp/cp.txt)"

# 终端 1：启动服务提供方
java -cp "$CP" com.demo.rpc.app.RpcProviderMain 18080

# 终端 2：启动消费方
java -cp "$CP" com.demo.rpc.app.RpcConsumerMain 127.0.0.1:18080
```

预期输出：

```
hello    = Hello, gRPC & Netty!
add      = 579
getUser  = User{id=2, name='李四', age=35}
listUsers= 2 -> [User{id=1, name='张三', age=28}, User{id=2, name='李四', age=35}]
CONSUMER_DONE
```

### 4. gRPC 四种模式演示

```bash
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp-grpc.txt -pl rpc-grpc
CP="rpc-grpc/target/classes:$(cat /tmp/cp-grpc.txt)"
java -cp "$CP" com.demo.rpc.grpc.GrpcDemoMain 19090
```

演示在同一进程内起 gRPC 服务端与客户端，走真实 HTTP/2 网络通信，依次展示四种流模式、Deadline 与拦截器日志。

### 5. OpenFeign 跨进程演示

```bash
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp-feign.txt -pl rpc-feign
CP="rpc-feign/target/classes:$(cat /tmp/cp-feign.txt)"

# 终端 1：启动 REST 服务提供方
java -cp "$CP" com.demo.rpc.feign.FeignProviderApp --server.port=18082

# 终端 2：启动 Feign 消费方
java -cp "$CP" com.demo.rpc.feign.FeignConsumerApp --user.service.url=http://127.0.0.1:18082
```

预期输出：

```
getUser(1) = UserDto[id=1, name=张三, age=28]
listUsers = [UserDto[id=1, name=张三, age=28], UserDto[id=2, name=李四, age=35]]
createUser = UserDto[id=3, name=王五, age=40]
捕获预期异常: RemoteServiceException
FEIGN_CONSUMER_DONE
```

### 6. gRPC TLS / mTLS 演示

```bash
# 生成证书（输出到 /tmp/grpc-tls，含 CA / 服务端 / 客户端证书，自动转 PKCS#8）
bash rpc-grpc/src/main/certs/generate-certs.sh /tmp/grpc-tls

CP="rpc-grpc/target/classes:$(cat /tmp/cp-grpc.txt)"
java -cp "$CP" com.demo.rpc.grpc.GrpcTlsDemoMain /tmp/grpc-tls
```

预期：单向 TLS 与 mTLS 均调用成功；两个负向场景（mTLS 服务端拒绝无证书客户端、客户端不信任服务端 CA）均按预期返回 `UNAVAILABLE`。

### 7. Java RMI 跨进程演示

```bash
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp-rmi.txt -pl rpc-rmi
CP="rpc-rmi/target/classes:$(cat /tmp/cp-rmi.txt)"

# 终端 1：启动 Registry + 远程对象服务
java -cp "$CP" com.demo.rpc.rmi.server.RmiServerMain 11999

# 终端 2：通过 Stub 调用，并触发服务端反向回调
java -cp "$CP" com.demo.rpc.rmi.client.RmiClientMain 11999
```

预期输出：

```
hello = Hello, RMI! (from Java RMI)
getUser(1) = User{id=1, name='张三', age=28}
捕获预期异常: ServerException -> ... nested exception is: java.rmi.RemoteException: 服务端模拟异常
RMI 回调到达客户端: User{id=3, name='王五', age=40}
RMI_CLIENT_DONE
```

## 关键代码索引

| 主题 | 文件 |
|---|---|
| 协议帧定义 | `rpc-common/.../protocol/RpcProtocol.java` |
| 粘包拆包 | `rpc-common/.../codec/LengthFieldResolver.java` |
| 帧编解码 | `rpc-common/.../codec/RpcFrameDecoder.java` / `RpcFrameEncoder.java` |
| 序列化 SPI | `rpc-common/.../serialization/Serializer.java` |
| Protobuf 序列化 | `rpc-common/.../serialization/ProtobufSerializer.java` |
| Netty 服务端 | `rpc-core/.../server/RpcServer.java` |
| 客户端/动态代理 | `rpc-core/.../client/RpcClient.java` |
| 请求-响应关联 | `rpc-core/.../client/PendingCalls.java` |
| 连接管理/心跳 | `rpc-core/.../client/ConnectionManager.java` |
| 负载均衡 | `rpc-core/.../loadbalance/` |
| gRPC 服务实现 | `rpc-grpc/.../server/RouteGuideServiceImpl.java` |
| gRPC 四种模式客户端 | `rpc-grpc/.../client/RouteGuideClient.java` |
| gRPC 拦截器 | `rpc-grpc/.../interceptor/` |
| gRPC TLS 服务端/客户端 | `rpc-grpc/.../tls/GrpcTlsServer.java`、`GrpcTlsClient.java` |
| TLS 证书生成 | `rpc-grpc/src/main/certs/generate-certs.sh` |
| TLS 演示主类 | `rpc-grpc/.../GrpcTlsDemoMain.java` |
| OpenFeign 客户端接口 | `rpc-feign/.../api/UserClient.java` |
| OpenFeign 配置 | `rpc-feign/.../config/FeignConfig.java`（含 SafeRetryer、ErrorDecoder、TraceInterceptor） |
| OpenFeign 演示 | `rpc-feign/.../FeignProviderApp.java`、`FeignConsumerApp.java` |
| RMI 远程接口/DTO | `rpc-rmi/.../api/UserServiceRemote.java`、`User.java`、`UserCallback.java` |
| RMI 服务端 | `rpc-rmi/.../server/UserServiceImpl.java`、`RmiServerMain.java` |
| RMI 客户端/回调 | `rpc-rmi/.../client/RmiClientMain.java`、`UserCallbackImpl.java` |
| proto 定义 | `rpc-common/src/main/proto/rpc_envelope.proto`、`rpc-grpc/src/main/proto/route_guide.proto` |

## 注意事项

- 内存注册中心仅用于演示/单进程测试，生产环境请替换为 Nacos/Zookeeper/Etcd。
- gRPC 四种模式演示使用 plaintext（明文），仅限内网开发调试；生产请使用 `GrpcTlsServer` / `GrpcTlsClient` 的 TLS/mTLS 示例。
- TLS 演示使用自签 CA 与临时私钥，输出到 `/tmp/grpc-tls`，**不要提交到 Git 仓库**；生产应使用私有 CA/公共 CA 并将私钥放在 KMS/Secret Manager。
- 证书 SAN 必须包含客户端实际连接的域名或 IP（示例已包含 `DNS:localhost` 与 `IP:127.0.0.1`）。
- OpenFeign 演示用 `url` 直连以便无注册中心也能跑通；生产去掉 `url` 后由 Spring Cloud LoadBalancer 从 Nacos/Eureka 发现实例。
- RMI 示例仅用于教学与老系统维护参考：Java-only、`serialVersionUID` 强耦合、动态端口穿透防火墙困难、Java 反序列化有安全风险，新项目不建议采用。RMI 演示使用 Registry 端口 11999（避开默认 1099 冲突）。
- 协议设计刻意保留了压缩字段（`Compressor`），但示例默认不压缩；大包场景可开启 GZIP 并设置阈值。
