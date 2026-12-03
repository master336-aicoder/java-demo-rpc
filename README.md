# Java RPC 与通信深度实践

配套技术博客《Java RPC 与通信深度实践：从手写 Netty 框架到 gRPC 生产落地》的完整可运行代码。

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
| JUnit | 5.11.4 |

## 模块结构

```
java-demo-rpc/
├── rpc-common/   协议帧（RpcProtocol）、序列化器（JDK/JSON/Protobuf）、编解码器、压缩
├── rpc-core/     Netty 服务端/客户端、连接池、心跳、超时重试、注册中心、负载均衡
├── rpc-grpc/     gRPC 四种通信模式、客户端/服务端拦截器、健康检查、反射
├── rpc-app/      业务接口与实现、启动入口、端到端测试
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

## 快速开始

### 1. 环境要求

JDK 21+，Maven 3.9+，需要能访问 Maven 中央仓库（下载 gRPC/Protobuf 依赖）。

### 2. 编译与测试

```bash
mvn clean test
```

预期：27 个测试全部通过（FrameCodecTest 3 + SerializerTest 6 + GrpcEndToEndTest 5 + RpcEndToEndTest 4 = 18 个测试方法，含参数化共 27 个断言场景），`BUILD SUCCESS`。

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
| 幂等重试注解 | `rpc-core/.../client/Idempotent.java` |
| 负载均衡 | `rpc-core/.../loadbalance/` |
| gRPC 服务实现 | `rpc-grpc/.../server/RouteGuideServiceImpl.java` |
| gRPC 四种模式客户端 | `rpc-grpc/.../client/RouteGuideClient.java` |
| 拦截器 | `rpc-grpc/.../interceptor/` |
| proto 定义 | `rpc-common/src/main/proto/rpc_envelope.proto`、`rpc-grpc/src/main/proto/route_guide.proto` |

## 注意事项

- 内存注册中心仅用于演示/单进程测试，生产环境请替换为 Nacos/Zookeeper/Etcd。
- gRPC 演示使用 plaintext（明文），生产必须配置 TLS。
- 协议设计刻意保留了压缩字段（`Compressor`），但示例默认不压缩；大包场景可开启 GZIP 并设置阈值。
