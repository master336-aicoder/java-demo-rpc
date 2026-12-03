# Java RPC 与通信深度实践：手写 Netty、gRPC、OpenFeign 与 RMI 全解析

> 配套代码仓库：`https://pa.master336.cn:3080/share/java-demo-rpc.git`
> 所有代码均在麒麟 V10 + JDK 21 + Maven 3.9.9 环境编译、运行、测试通过（20 个测试全部通过）。
> 本文涉及的版本：Netty 4.1.115.Final、gRPC 1.68.1、Protobuf 3.25.5、Jackson 2.15.4、Spring Boot 3.2.5、Spring Cloud 2023.0.1、JUnit 5.11.4。

---

## 目录

1. [为什么需要 RPC：从一次函数调用说起](#1)
2. [RPC 的本质：拆开一个"透明调用"的黑盒](#2)
3. [网络编程地基：从 Socket 到 Reactor 模型](#3)
4. [Netty 深入：线程模型、ByteBuf 与粘包拆包](#4)
5. [序列化：数据如何在网络上"说同一种语言"](#5)
6. [手写 RPC 框架：协议、注册发现、负载均衡与可靠性](#6)
7. [gRPC 深入：HTTP/2、四种流模式与拦截器](#7)
8. [方案对比与选型：手写 RPC、gRPC、OpenFeign 与 RMI](#8)
9. [生产落地：性能调优、可观测性与典型踩坑](#9)
10. [附录：验证环境与完整运行记录](#10)
11. [OpenFeign：Spring Cloud 生态的声明式 HTTP 客户端](#11)
12. [gRPC TLS / mTLS：从证书生成到双向认证](#12)
13. [RMI：Java 原生的分布式对象调用](#13)

---

<a id="1"></a>

## 1. 为什么需要 RPC：从一次函数调用说起

先看一段再普通不过的 Java 代码：

```java
User user = userService.getUser(1001L);
```

当 `userService` 和调用方在同一个 JVM 里时，这只是一次栈帧的压入弹出，纳秒级完成。但一旦 `userService` 部署在另一台机器的另一个进程里，这次调用就要跨越网络。RPC（Remote Procedure Call，远程过程调用）要解决的核心问题就是：

> **让"跨网络的调用"在写法和语义上尽可能像"本地函数调用"，同时不掩盖分布式的本质。**

注意后半句。很多 RPC 框架的"陷阱"恰恰在于它伪装得太像本地调用，让人忘记了：

- 网络是不可靠的：会超时、会丢包、会乱序、连接会断；
- 远端会崩溃、会重启，进程间时间是不同步的；
- 序列化会丢信息（泛型、类型、对象身份）；
- 一次"调用"可能被重试，造成重复执行。

一个成熟的 RPC 框架，本质上是把这些分布式难题在"调用边界"上系统性处理掉，而不是假装它们不存在。

### 1.1 RPC 与 REST、消息队列的边界

| 维度 | RPC | REST/HTTP | 消息队列 |
|---|---|---|---|
| 交互范式 | 请求-响应（也支持流） | 请求-响应，资源导向 | 异步、事件驱动 |
| 耦合度 | 接口契约强耦合（IDL/接口类） | 契约松（JSON + URL） | 松（消息 schema） |
| 典型场景 | 服务间同步调用 | 对外开放 API | 解耦、削峰、广播 |
| 性能 | 高（二进制协议 + 长连接） | 中 | 高吞吐但不保证时延 |
| 代表 | gRPC、Dubbo、Thrift | Spring MVC | Kafka、RocketMQ |

选型不是非此即彼。真实系统里，对外用 REST，内部服务间用 RPC，异步链路用消息队列，是再常见不过的组合。

---

<a id="2"></a>

## 2. RPC 的本质：拆开一个"透明调用"的黑盒

一次 RPC 调用的完整链路可以拆成 6 个环节，理解它们就理解了所有 RPC 框架：

```
调用方                                              服务提供方
─────                                              ──────────
① 动态代理：接口方法 → RpcRequest
② 序列化：对象 → 字节流
③ 传输：字节流 → 网络 → 字节流
                                                   ④ 反序列化：字节流 → RpcRequest
                                                   ⑤ 反射调用：方法 + 参数 → 结果
                                                   ⑥ 序列化结果 → 回传
①' 反序列化响应 → 方法返回值
```

对应的核心组件：

1. **Client Stub（客户端存根）**：通常用 JDK 动态代理生成，把方法调用包装成统一的请求对象。
2. **Serializer（序列化器）**：对象与字节流的双向转换。
3. **Transport（传输层）**：长连接管理、编解码、请求响应关联。
4. **Server Stub（服务端存根）**：反射调用真实实现，处理异常。
5. **服务注册/发现**：调用方如何知道服务在哪个 IP:Port。
6. **可靠性组件**：超时、重试、心跳、负载均衡、熔断限流。

我们的手写框架就是按这个结构组织的：

```
java-demo-rpc/
├── rpc-common/     # 协议帧定义、序列化器、编解码器、压缩
├── rpc-core/       # Netty 服务端/客户端、连接池、注册中心、负载均衡
├── rpc-grpc/       # gRPC 四种通信模式、拦截器、健康检查
└── rpc-app/        # 业务接口与实现、启动入口、端到端测试
```

### 2.1 一个关键设计：请求 ID 与全双工复用

单条 TCP 连接上同时跑多个请求，响应可能乱序返回。怎么知道某个响应对应哪个请求？答案是**请求 ID**。

我们的帧头里有 8 字节的 `requestId`。客户端发请求时把 `requestId → CompletableFuture` 存入并发表；响应回来时按 ID 找到 Future 并 `complete`。这就是异步 RPC 的基础。

```java
// PendingCalls.java —— 未完成请求表
private final ConcurrentHashMap<Long, CompletableFuture<RpcResponse>> pending = new ConcurrentHashMap<>();

public CompletableFuture<RpcResponse> register(long requestId, long timeoutMillis) {
    CompletableFuture<RpcResponse> future = new CompletableFuture<>();
    pending.put(requestId, future);
    // 超时必须主动清理，否则长跑进程内存泄漏
    sweeper.schedule(() -> {
        CompletableFuture<RpcResponse> removed = pending.remove(requestId);
        if (removed != null && !removed.isDone()) {
            removed.completeExceptionally(new TimeoutException("RPC 调用超时: " + requestId));
        }
    }, timeoutMillis, TimeUnit.MILLISECONDS);
    return future;
}

public boolean complete(long requestId, RpcResponse response) {
    CompletableFuture<RpcResponse> future = pending.remove(requestId);
    return future != null && future.complete(response);
}
```

这里有个容易被忽略的坑：**迟到的响应**。请求超时被清理后，响应才姗姗来迟，此时 `pending.remove()` 返回 null，响应被安全丢弃。如果没有这层保护，迟到的响应可能错误地完成一个已经被复用的请求 ID。

---

<a id="3"></a>

## 3. 网络编程地基：从 Socket 到 Reactor 模型

要理解 Netty，必须先理解它要解决什么问题。

### 3.1 五种 IO 模型（Unix 网络编程经典分类）

1. **阻塞 IO（BIO）**：`read()` 会一直阻塞到数据就绪。一个连接一个线程，1000 个连接就要 1000 个线程，上下文切换成本高。
2. **非阻塞 IO（NIO）**：`read()` 立即返回，没数据返回 -1。需要不断轮询，浪费 CPU。
3. **IO 多路复用（select/poll/epoll）**：一个线程监听多个 fd，哪个就绪就处理哪个。这是 Netty/Redis/Nginx 的基石。
4. **信号驱动 IO**：很少用。
5. **异步 IO（AIO）**：内核完成读写后回调通知。Linux 下支持不完善，Java 在 Linux 上默认仍用 epoll（NIO）。

Java 的 NIO 对应的就是第三种：**IO 多路复用**。

### 3.2 手写 NIO Echo Server：理解 Selector

```java
// 一个最简单的 NIO 服务器骨架（帮助理解，非生产代码）
Selector selector = Selector.open();
ServerSocketChannel server = ServerSocketChannel.open();
server.configureBlocking(false);
server.bind(new InetSocketAddress(8080));
server.register(selector, SelectionKey.OP_ACCEPT);

while (true) {
    selector.select();                       // 阻塞直到有事件就绪
    Set<SelectionKey> keys = selector.selectedKeys();
    for (SelectionKey key : keys) {
        if (key.isAcceptable()) {
            SocketChannel client = server.accept();
            client.configureBlocking(false);
            client.register(selector, SelectionKey.OP_READ);
        } else if (key.isReadable()) {
            SocketChannel client = (SocketChannel) key.channel();
            ByteBuffer buffer = ByteBuffer.allocate(1024);
            int n = client.read(buffer);
            if (n > 0) { /* 处理数据 */ }
        }
    }
    keys.clear();
}
```

这段代码暴露了原生 NIO 的几个痛点：

- **粘包/半包要自己处理**：TCP 是字节流，没有消息边界。`read()` 可能读到半条消息，也可能一次读到多条。
- **Buffer 操作繁琐**：flip/clear/compact 极易出错。
- **事件循环和业务处理混在一起**：一个慢操作会阻塞整个 selector。
- **异常和连接关闭处理复杂**：`read()` 返回 -1、抛出 `ClosedChannelException` 都要处理。

### 3.3 Reactor 线程模型

Netty 基于 Reactor 模式，有三种变体：

**单 Reactor 单线程**：一个线程处理 accept、read、业务、write。简单但吞吐量低，一个慢操作全阻塞。

**单 Reactor 多线程**：一个 Reactor 线程处理所有 IO 事件，业务逻辑丢给线程池。但 accept 和所有连接的 read 都在一个线程，高并发时有瓶颈。

**主从 Reactor 多线程**（Netty 默认推荐）：

```
        Main Reactor (bossGroup, 1 线程)
                  │ accept
                  ▼
        Sub Reactor (workerGroup, N 线程)
          │         │         │
       Channel1  Channel2  Channel3   ← 每个 Channel 固定绑定一个 EventLoop
          │         │         │
                  ▼
          业务线程池 (bizExecutor)
```

关键约束：**一个 Channel 一旦注册到某个 EventLoop，整个生命周期都由这个线程处理**。这保证了 handler 内的状态不需要加锁——这是 Netty 高并发的秘密之一。

我们的服务端就是主从 Reactor + 独立业务线程池：

```java
// RpcServer.java
private final EventLoopGroup bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("rpc-boss"));
private final EventLoopGroup workerGroup = new NioEventLoopGroup(0, new DefaultThreadFactory("rpc-worker"));
private final ThreadPoolExecutor bizExecutor;  // 业务线程池，与 IO 线程隔离

// IO 线程只做解码和任务分发，反射调用丢到业务线程池
bizExecutor.execute(() -> handleRequest(ctx, request, serializer, serializerType, requestId));
```

**为什么必须隔离业务线程池？** 因为如果业务方法里有数据库查询、远程调用等慢操作，直接在 EventLoop 里执行会阻塞整个 reactor，导致其他连接全部卡住。这是 Netty 使用中最常见的性能事故。

---

<a id="4"></a>

## 4. Netty 深入：线程模型、ByteBuf 与粘包拆包

### 4.1 ByteBuf：比 ByteBuffer 更好用的缓冲区

JDK 的 `ByteBuffer` 只有一个 position 指针，读写切换要手动 flip，非常容易出错。Netty 的 `ByteBuf` 用两个指针解决了这个问题：

```
+-------------------+-------------------+-------------------+
|  discarded bytes  |  readable bytes  |  writable bytes   |
+-------------------+-------------------+-------------------+
                    ^                   ^
                  readerIndex        writerIndex
```

- `read*` 操作移动 `readerIndex`
- `write*` 操作移动 `writerIndex`
- 不需要 flip
- 支持 `markReaderIndex()` / `resetReaderIndex()`，这是处理半包的关键

更重要的是 ByteBuf 支持**引用计数**和**池化**：

```java
// 池化分配器：减少 GC 压力
ByteBufAllocator.DEFAULT.buffer(256);
```

生产环境强烈建议开启池化（Netty 4 默认 `PooledByteBufAllocator`），尤其在高 QPS 的 RPC 场景。用完的 ByteBuf 必须正确 release，否则会造成堆外内存泄漏——Netty 提供 `LeakDetector` 来检测。

### 4.2 ChannelPipeline：责任链模式

Netty 的每个 Channel 有一条 Pipeline，由一系列 ChannelHandler 组成。入站（inbound）从 head 流向 tail，出站（outbound）从 tail 流向 head。

我们的 RPC pipeline 组装如下：

```java
// ChannelPipelineFactory.java
pipeline.addLast("frameDecoder", LengthFieldResolver.decoder())  // ① 粘包拆包
        .addLast("rpcDecoder", new RpcFrameDecoder())            // ② 解析帧头
        .addLast("idle", new IdleStateHandler(60, 15, 0, SECONDS)) // ③ 心跳
        .addLast("rpcEncoder", new RpcFrameEncoder())            // ④ 编码
        .addLast("business", handler);                           // ⑤ 业务处理
```

handler 的顺序至关重要：解码器必须在业务 handler 之前，编码器负责把业务写出的 RpcFrame 编码成 ByteBuf。

### 4.3 粘包拆包：LengthFieldBasedFrameDecoder 参数详解

TCP 是字节流协议，没有消息边界。假设客户端连续发两帧 A 和 B，服务端可能：

- 一次 `read()` 读到 A + B 的全部字节（粘包）
- 读到 A 的前半部分（半包）
- 读到 A 的全部 + B 的前半部分

`LengthFieldBasedFrameDecoder` 通过消息头中的长度字段解决。它有 5 个关键参数，最容易搞混：

```java
new LengthFieldBasedFrameDecoder(
    maxFrameLength,        // ① 最大帧长度，超过则抛 TooLongFrameException
    lengthFieldOffset,     // ② 长度字段的起始偏移
    lengthFieldLength,     // ③ 长度字段占几个字节
    lengthAdjustment,      // ④ 长度字段的值需要加上多少才是 body 长度
    initialBytesToStrip);  // ⑤ 解码后剥掉开头多少字节
```

我们的协议帧格式：

```
偏移  长度  字段
0     4     magic (0xCAFEBABE)
4     1     version
5     1     messageType
6     1     serializer
7     1     compressor
8     8     requestId
16    4     bodyLength    ← 长度字段，值为 body 字节数
20    N     body
```

对应配置：

```java
// LengthFieldResolver.java
return new LengthFieldBasedFrameDecoder(
        MAX_FRAME_LENGTH,  // 64MB
        16,   // lengthFieldOffset：跳过前面 16 字节
        4,    // lengthFieldLength：int 占 4 字节
        0,    // lengthAdjustment：length 字段值就是 body 长度
        0);   // initialBytesToStrip：保留完整帧，交给 RpcFrameDecoder 解析头
```

Netty 内部计算一帧总长的公式是：

```
frameLength = lengthFieldValue + lengthAdjustment + lengthFieldEndOffset
            = bodyLength + 0 + (16 + 4)
            = bodyLength + 20
```

这正好等于我们的帧总长（20 字节头 + body）。

**验证**：我们的 `FrameCodecTest` 用 EmbeddedChannel 模拟了三种情况，全部通过：

```java
@Test
void splitFrameShouldWaitForFullBody() {
    // 把一帧拆成两半写入，解码器必须等到完整帧才输出
    ByteBuf part1 = Unpooled.wrappedBuffer(bytes, 0, 12);
    assertThat(Boolean.TRUE.equals(channel.writeInbound(part1))).isFalse();  // 半包不出帧
    ByteBuf part2 = Unpooled.wrappedBuffer(bytes, 12, bytes.length - 12);
    assertThat(Boolean.TRUE.equals(channel.writeInbound(part2))).isTrue();  // 补齐后出帧
}

@Test
void twoFramesInOneBufferShouldDecodeSeparately() {
    // 两帧合并成一次写入，解码器必须拆成两个独立帧
    ByteBuf combined = Unpooled.buffer().writeBytes(b1).writeBytes(b2);
    channel.writeInbound(combined);
    // 依次读出 requestId=1 和 requestId=2 两个帧
}
```

### 4.4 心跳与空闲检测

长连接最大的隐患是"半开连接"——对端进程崩溃，本端不知道，连接一直占着资源。Netty 的 `IdleStateHandler` 解决：

```java
// 客户端：写空闲 15 秒发心跳，读空闲 60 秒判定连接死亡
new IdleStateHandler(60, 15, 0, TimeUnit.SECONDS)
```

```java
// 收到 IdleStateEvent.WRITER_IDLE 时发送心跳帧
@Override
public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
    if (evt instanceof IdleStateEvent e && e.state() == IdleState.WRITER_IDLE) {
        ctx.writeAndFlush(RpcFrame.heartbeat(heartbeatId.incrementAndGet()));
    }
}
```

服务端收到 HEARTBEAT 帧直接回 HEARTBEAT_ACK。这样双方都能及时发现死连接。

---

<a id="5"></a>

## 5. 序列化：数据如何在网络上"说同一种语言"

序列化是 RPC 的性能与兼容性关键。我们实现了三种，用同一个 SPI 接口抽象：

```java
public interface Serializer {
    RpcProtocol.Serializer type();                    // 1 字节 type code
    byte[] serialize(Object object) throws Exception;
    <T> T deserialize(byte[] data, Type type) throws Exception;
}
```

### 5.1 三种序列化器对比

| 序列化器 | 优点 | 缺点 | 适用场景 |
|---|---|---|---|
| JDK 原生 | 零依赖、保留泛型 | 体积大、慢、跨语言不可用、**反序列化安全漏洞** | 受信内网、双端都是 JVM |
| JSON (Jackson) | 可读、跨语言、生态好 | 体积中等、类型信息需额外携带 | 通用、调试友好的场景 |
| Protobuf | 紧凑、快、强 schema、跨语言 | 需要预定义 .proto、不能反射任意对象 | 高性能、多语言、长期演进 |

我们的选择：**演示框架默认用 JSON**，因为业务 POJO 无需额外定义 schema；**gRPC 强制用 Protobuf**，因为这是 gRPC 的契约基础。

### 5.2 一个真实的坑：泛型返回类型

调用 `List<User> listUsers()` 时，如果客户端把响应用 JSON 反序列化成 `Object`，得到的是 `List<LinkedHashMap>`，而不是 `List<User>`。

我们的解法是把"业务返回值"先序列化成字节，放进 `RpcResponse.dataBytes`，客户端按方法签名的 `Type` 二次反序列化：

```java
// 服务端：反射调用后先把结果序列化成字节
Object result = method.invoke(service, request.getParameters());
byte[] resultBytes = serializer.serialize(result);
response = RpcResponse.ok(request.getRequestId(), resultBytes, cost);

// 客户端：按方法返回类型还原
Type returnType = method.getGenericReturnType();
return SerializerManager.get(serializerType)
        .deserialize(response.getDataBytes(), returnType);
```

Jackson 用 `constructType(Type)` 正确还原泛型：

```java
JavaType javaType = mapper.getTypeFactory().constructType(type);
return mapper.readValue(data, javaType);
```

集成测试 `genericReturnType()` 验证了这一点：返回的 `List` 里确实是 `User` 对象而不是 `Map`。

### 5.3 Protobuf 编码原理：为什么又小又快

Protobuf 的紧凑来自 **Varint 编码** 和 **字段编号**：

- **不需要字段名**：wire format 里只有字段编号（tag），字段名在 .proto 里，双方共享 schema。
- **Varint**：小整数用 1 字节，而不是固定 4/8 字节。每个字节最高位表示"后面还有没有"，低 7 位存数据。

以 `int32 value = 150` 为例：

```
150 的二进制：10010110
Varint 编码： 10010110 00000001  →  0x96 0x01（2 字节）
解码：低7位 0010110=22，最高位1表示继续；下一字节 0000001=1，
      1<<7 + 22 = 150
```

- **ZigZag**：负数用 Varint 会很浪费（补码高位全是 1），所以 `sint32/sint64` 用 ZigZag 把负数映射成正数：`(n << 1) ^ (n >> 31)`。`-1 → 1`，`1 → 2`，`-2 → 3`。
- **Wire Type**：tag = `(field_number << 3) | wire_type`，wire_type 决定后面跟的是 Varint、fixed64、length-delimited 还是 fixed32。

这也是为什么 Protobuf 不能像 JSON 那样"反射任意对象"——**没有 schema 就不知道字段编号对应什么**。我们的 `ProtobufSerializer` 遇到不支持的 POJO 会明确报错而不是静默降级：

```java
throw new IllegalArgumentException("Protobuf 需要 schema，无法序列化 "
        + object.getClass().getName() + "；请定义 .proto 或改用 JSON 序列化");
```

### 5.4 Schema 演进的兼容性原则

Protobuf 的核心价值之一是向前/向后兼容。规则：

- ✅ 可以新增字段（老版本忽略新字段）
- ✅ 可以删除字段（但要保留字段编号，标记为 `reserved`）
- ✅ 可以改字段名（wire format 只看编号）
- ❌ 不能改字段编号
- ❌ 不能改字段类型（除非兼容，如 int32→int64 需谨慎）

JSON 没有这种强约束，所以跨版本演进要靠约定（如"只增不删"、"未知字段忽略"）。我们在 JsonSerializer 里配置了 `FAIL_ON_UNKNOWN_PROPERTIES=false`，就是为了实现"新增字段不会让旧客户端崩溃"的向前兼容。

---

<a id="6"></a>

## 6. 手写 RPC 框架：协议、注册发现、负载均衡与可靠性

### 6.1 完整调用链复盘

把前面所有组件串起来，一次 `userService.getUser(1L)` 的完整路径：

```
1. JDK 动态代理拦截 getUser(1L)
   ↓
2. 构造 RpcRequest{requestId, interfaceName, methodName, parameterTypes, parameters}
   ↓
3. 服务发现：discover(UserService.class.getName()) → [实例列表]
   ↓
4. 负载均衡：从实例列表中选一个 target
   ↓
5. 序列化 RpcRequest → byte[]
   ↓
6. 封装 RpcFrame(REQUEST, JSON, NONE, frameId, body)
   ↓
7. RpcFrameEncoder 编码为 20字节头 + body，写入 Channel
   ↓  ──────────── 网络 ────────────
8. 服务端 LengthFieldBasedFrameDecoder 拆出完整帧
   ↓
9. RpcFrameDecoder 解析帧头，得到 requestId / serializer
   ↓
10. 反序列化 byte[] → RpcRequest
   ↓
11. 投递到业务线程池
   ↓
12. 反射调用：services.get(interfaceName).getClass().getMethod(name, types).invoke(...)
   ↓
13. 序列化结果 → RpcResponse.dataBytes
   ↓
14. 编码响应帧回传
   ↓  ──────────── 网络 ────────────
15. 客户端按 frameId 找到 CompletableFuture 并 complete
   ↓
16. 按方法返回类型反序列化 dataBytes → User 对象 → 返回给调用方
```

### 6.2 协议头设计：每个字段都有理由

```java
// RpcProtocol.java
public final class RpcProtocol {
    public static final int MAGIC = 0xCAFE_BABE;      // 快速识别非法包，防止误连
    public static final byte VERSION_1 = 1;           // 协议版本，为演进留口子
    public static final int HEADER_LENGTH = 20;
}
```

| 字段 | 字节 | 作用 |
|---|---|---|
| magic | 4 | 防误连（连到 Redis 等别的协议能立刻识别） |
| version | 1 | 协议演进，双端版本不兼容时可拒绝 |
| messageType | 1 | 区分 REQUEST/RESPONSE/HEARTBEAT/ACK |
| serializer | 1 | 1 字节选择算法，双端查表 |
| compressor | 1 | 压缩标志，大包压缩 |
| requestId | 8 | 全双工复用的关联键 |
| bodyLength | 4 | 粘包拆包依据 |

**设计原则**：协议头尽量小但完整。少了会导致能力缺失，多了浪费带宽（每个 RPC 都要传）。

### 6.3 服务注册与发现

```java
public interface ServiceRegistry extends ServiceDiscovery {
    void register(ServiceMeta meta);
    void unregister(ServiceMeta meta);
    boolean renew(String serviceName, String host, int port);
    List<ServiceMeta> snapshot();
}
```

我们提供了内存实现 `InMemoryServiceRegistry`，带 TTL 租约：

```java
// 注册时记录租约
list.add(new Lease(meta));

// 发现时过滤掉过期和禁用的实例
public List<ServiceMeta> discover(String serviceName) {
    long now = System.currentTimeMillis();
    List<ServiceMeta> alive = new ArrayList<>();
    for (Lease lease : list) {
        if (!lease.meta.isDisabled() && now - lease.lastRenew < ttlMillis) {
            alive.add(lease.meta);
        }
    }
    return alive;
}
```

**必须明确**：内存注册中心只适合单进程测试。生产环境要换成 Nacos/Zookeeper/Etcd，并且需要考虑：

- 变更推送（而不是客户端轮询）
- 客户端缓存 + 故障降级（注册中心挂了不能影响已有调用）
- 实例健康检查与自我保护（网络分区时不要误删健康实例）
- AP vs CP 的取舍（Nacos 支持两种模式）

### 6.4 负载均衡

我们实现两种策略：

**轮询**（RoundRobin）：

```java
AtomicInteger counter = counters.computeIfAbsent(serviceName, k -> new AtomicInteger());
int index = (counter.getAndIncrement() & Integer.MAX_VALUE) % instances.size();
return instances.get(index);
```

`& Integer.MAX_VALUE` 防止计数器溢出后取模变负数。

**一致性哈希**（ConsistentHash）：适合带本地缓存/会话粘连的调用。用 160 个虚拟节点让实例分布更均匀：

```java
for (ServiceMeta meta : instances) {
    for (int i = 0; i < VIRTUAL_NODES; i++) {
        ring.put(hash(meta.address() + "#" + i), meta);
    }
}
```

实例上下线时，只有环上相邻虚拟节点对应的请求会被重新路由，而不是全量洗牌。这对缓存命中率至关重要。

### 6.5 可靠性：重试的正确姿势

**这是最容易出生产事故的地方。**

我们的策略：只有标注了 `@Idempotent` 的方法才启用超时重试。

```java
boolean idempotent = method.isAnnotationPresent(Idempotent.class);
int attempts = idempotent ? maxAttempts : 1;

for (int attempt = 1; attempt <= attempts; attempt++) {
    try {
        return doInvoke(target.address(), interfaceClass, method, args);
    } catch (TimeoutException | IOException e) {
        // 只对连接/超时类失败重试，且换一个实例
        connectionManager.invalidate(target.address());
        if (attempt < attempts) {
            TimeUnit.MILLISECONDS.sleep(50L * attempt);  // 退避
        }
    }
}
```

为什么要这么保守？考虑一个场景：`createOrder` 调用超时了，但服务端其实已经成功创建订单，只是响应在网络上丢了。如果客户端盲目重试，就会创建两个订单——**重复扣款、重复发货**。

正确的做法：

1. 幂等操作（查询、幂等写）可以重试；
2. 非幂等操作需要**幂等键**（请求带唯一 ID，服务端去重）才能重试；
3. 重试要有次数上限和退避，避免雪崩；
4. 重试要换实例（原实例可能已故障）。

### 6.6 异常传播

服务端反射调用抛出的异常不能把堆栈直接回传（安全风险 + 序列化复杂），我们的处理：

```java
} catch (InvocationTargetException e) {
    Throwable target = e.getTargetException();
    log.warn("业务方法抛出异常: {}.{}, cause={}", ..., target.toString());
    response = RpcResponse.error(request.getRequestId(), INTERNAL_ERROR,
            target.getClass().getName() + ": " + target.getMessage());
}
```

客户端还原成 `RpcException`：

```java
if (!response.isSuccess()) {
    throw new RpcException(response.getCode(), response.getMessage());
}
```

还有个动态代理的细节：`InvocationHandler` 只能抛接口方法声明的受检异常，否则会包装成 `UndeclaredThrowableException`。我们把所有底层失败统一包装成运行时的 `RpcException`：

```java
if (lastError instanceof RuntimeException re) {
    throw re;
}
throw new RpcException(RpcResponse.TIMEOUT, "RPC 调用失败: " + lastError);
```

### 6.7 服务端线程池的过载保护

```java
this.bizExecutor = new ThreadPoolExecutor(
        cores * 2, cores * 4,
        60L, TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(2048),     // 有界队列！
        new DefaultThreadFactory("rpc-biz"),
        overloadRejectHandler());           // 显式拒绝策略
```

**队列必须有界**。无界队列在流量洪峰时会堆积 millions of tasks，最终 OOM。有界队列 + 明确的拒绝策略，让过载以"快速失败"的形式暴露，而不是拖垮整个进程。

---

<a id="7"></a>

## 7. gRPC 深入：HTTP/2、四种流模式与拦截器

gRPC = HTTP/2 + Protobuf + 一套规范的调用语义。它不是简单的"更好的 RPC 框架"，而是把 Google 内部 Stubby 的经验标准化了。

### 7.1 为什么是 HTTP/2

HTTP/1.1 有几个问题不适合 RPC：

- **队头阻塞**：同一个连接上请求必须串行（pipelining 实践上不可用）。
- **头部冗余**：每次请求都带完整 header，无压缩。
- **单向**：只能客户端发起请求。

HTTP/2 提供：

- **多路复用**：一个 TCP 连接上并发多个 stream，互不阻塞。
- **HPACK 头部压缩**：大幅减少头部开销。
- **双向流**：一个 stream 内双方都能连续发消息。
- **流优先级与流量控制**：精细控制资源。

gRPC 的消息映射：

```
HTTP/2 Header  →  :method POST, :path /package.Service/Method,
                  content-type application/grpc, grpc-encoding...
HTTP/2 Data    →  [1字节压缩标志][4字节消息长度][Protobuf 消息体] ...
HTTP/2 Trailer →  grpc-status: 0, grpc-message: ...
```

### 7.2 四种通信模式完整实现

我们的 `route_guide.proto` 在一个服务里定义了四种模式：

```protobuf
service RouteGuide {
  rpc GetFeature(Point) returns (Feature) {}                      // 一元
  rpc ListFeatures(Rectangle) returns (stream Feature) {}         // 服务端流
  rpc RecordRoute(stream Point) returns (RouteSummary) {}         // 客户端流
  rpc RouteChat(stream RouteNote) returns (stream RouteNote) {}   // 双向流
}
```

**模式一：一元 RPC（Unary）**

最简单，一个请求一个响应。但要注意错误传播：

```java
// 服务端：非法参数返回 INVALID_ARGUMENT
if (超出范围) {
    responseObserver.onError(Status.INVALID_ARGUMENT
            .withDescription("经纬度超出范围").asRuntimeException());
    return;
}
responseObserver.onNext(feature);
responseObserver.onCompleted();   // 别忘了！少了它客户端会一直等

// 客户端：捕获 StatusRuntimeException
try {
    Feature f = blockingStub.withDeadlineAfter(3, SECONDS).getFeature(point);
} catch (StatusRuntimeException e) {
    log.warn("status={}", e.getStatus().getCode());
}
```

**必须调用 `onCompleted()` 或 `onError()`**，否则流永远不结束，客户端一直阻塞到 deadline。

**模式二：服务端流式（Server Streaming）**

客户端发一个请求，服务端返回一串。阻塞 stub 用 `Iterator` 消费：

```java
Iterator<Feature> it = blockingStub.listFeatures(rect);
it.forEachRemaining(result::add);
```

服务端按需 `onNext` 多次：

```java
features.stream().filter(在矩形内).forEach(responseObserver::onNext);
responseObserver.onCompleted();
```

典型场景：文件下载、批量数据推送、实时行情。

**模式三：客户端流式（Client Streaming）**

客户端发一串，服务端回一个汇总。用异步 stub 拿到 `requestObserver`：

```java
StreamObserver<Point> requestObserver = asyncStub.recordRoute(new StreamObserver<>() {
    @Override public void onNext(RouteSummary summary) { future.complete(summary); }
    @Override public void onError(Throwable t) { future.completeExceptionally(t); }
    @Override public void onCompleted() { }
});
points.forEach(requestObserver::onNext);
requestObserver.onCompleted();   // 告诉服务端"我发完了"
```

服务端在 `onCompleted` 时汇总：

```java
@Override
public StreamObserver<Point> recordRoute(StreamObserver<RouteSummary> responseObserver) {
    return new StreamObserver<>() {
        private int count;
        @Override public void onNext(Point p) { count++; }
        @Override public void onCompleted() {
            responseObserver.onNext(RouteSummary.newBuilder().setPointCount(count).build());
            responseObserver.onCompleted();
        }
    };
}
```

典型场景：分批上传、日志聚合。

**模式四：双向流式（Bidirectional Streaming）**

双方独立发送一串，顺序各自保证。这是最灵活也最容易出错的模式：

```java
@Override
public StreamObserver<RouteNote> routeChat(StreamObserver<RouteNote> responseObserver) {
    return new StreamObserver<>() {
        @Override
        public void onNext(RouteNote note) {
            String key = note.getLocation().getLatitude() + "," + note.getLocation().getLongitude();
            List<RouteNote> history = notes.computeIfAbsent(key, k -> new ArrayList<>());
            synchronized (history) {
                history.add(note);
                history.forEach(responseObserver::onNext);  // 回放历史
            }
        }
        @Override public void onCompleted() { responseObserver.onCompleted(); }
    };
}
```

**关键约束**：`StreamObserver` 不是线程安全的，不要并发调用 `onNext`。如果业务是异步的，要用锁或串行化到单线程。我们上面的 `synchronized(history)` 就是为了保证这一点。

典型场景：聊天、实时协作、游戏。

### 7.3 拦截器：横切关注点的正确位置

gRPC 的拦截器分客户端和服务端两种。我们实现了：

**客户端拦截器：注入元数据**

```java
public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions opts, Channel next) {
    return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, opts)) {
        @Override
        public void start(Listener<RespT> listener, Metadata headers) {
            headers.put(TRACE_ID, UUID.randomUUID().toString().replace("-", ""));
            headers.put(CLIENT_NAME, clientName);
            super.start(listener, headers);
        }
    };
}
```

**服务端拦截器：链路追踪 + 耗时统计**

```java
public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
    String traceId = headers.get(ClientMetadataInterceptor.TRACE_ID);
    final long start = System.nanoTime();

    ServerCall<ReqT, RespT> timedCall = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
        @Override
        public void close(Status status, Metadata trailers) {
            long costMs = (System.nanoTime() - start) / 1_000_000;
            log.info("gRPC 调用: method={}, traceId={}, status={}, cost={}ms", ...);
            trailers.put(COST_KEY, String.valueOf(costMs));
            super.close(status, trailers);
        }
    };
    return Contexts.interceptCall(Context.current().withValue(TRACE_ID, traceId),
            timedCall, headers, next);
}
```

拦截器适合放：认证鉴权、日志、metrics、链路追踪、限流。不适合放：业务逻辑。

### 7.4 Deadline：分布式系统的必备防护

gRPC 原生支持 Deadline，会沿调用链传播：

```java
blockingStub.withDeadlineAfter(3, TimeUnit.SECONDS).getFeature(point);
```

超时后服务端和客户端都会收到 `DEADLINE_EXCEEDED`，且**下游调用会自动带上剩余时间**，避免整条链路上每层都设 3 秒导致总超时翻倍。

**没有 Deadline 的 RPC 调用是生产事故之源**：一个下游卡住，上游线程全部堆积，最终雪崩。

### 7.5 健康检查与反射

我们的 `GrpcServer` 集成了：

```java
.addService(health.getHealthService())          // 健康检查
.addService(ProtoReflectionService.newInstance()) // 反射服务（grpcurl 可用）
```

有了反射服务，可以用 `grpcurl` 直接探测服务，无需本地有 .proto 文件：

```bash
grpcurl -plaintext localhost:19090 list
grpcurl -plaintext localhost:19090 describe demo.grpc.RouteGuide
```

### 7.6 生产环境的 gRPC 还需要什么

我们的演示用了 plaintext（明文），生产必须配置 TLS：

```java
// 伪代码：服务端
ServerBuilder.forPort(443)
    .useTransportSecurity(certFile, keyFile)
    .build();

// 客户端
ManagedChannelBuilder.forAddress(host, 443)
    .sslContext(GrpcSslContexts.forClient().trustManager(caFile).build())
    .build();
```

其他生产要素：

- **连接池与 keepalive**：`ManagedChannel` 本身是连接管理的，配置 keepalive 参数探测死连接。
- **重试策略**：gRPC 提供 `retryPolicy` service config，但要谨慎用于非幂等方法。
- **负载均衡**：可以用 `pick_first`（默认）或 `round_robin`，复杂场景用 xDS 或外部 LB。
- **maxInboundMessageSize**：默认 4MB，大消息要显式调大，但过大容易被 DoS。

---

<a id="8"></a>

## 8. 方案对比与选型：手写 RPC、gRPC、OpenFeign 与 RMI

### 8.1 四种方案对比

| 维度 | 手写 Netty RPC | gRPC | OpenFeign | Java RMI |
|---|---|---|---|---|
| 传输协议 | 自定义 TCP 二进制帧 | HTTP/2 + Protobuf | HTTP/1.1 + JSON（可换实现） | JRMP + Java 原生序列化 |
| 开发成本 | 高（协议、编解码、连接管理都要自己写） | 中（.proto 生成代码） | 极低（一个接口 + 注解） | 低（JDK 内置，无需依赖） |
| 可控性 | 极高，每个字节都可控 | 中，受框架约束 | 低，受 Spring MVC 契约约束 | 低，受 Java 对象模型约束 |
| 跨语言 | 需要各语言重写 | 天然支持（一份 .proto） | 差（本质是 Java/Spring 生态的 REST 客户端） | 不支持（Java-only） |
| 生态 | 自己建 | 成熟（服务网格、网关、可观测性） | 与 Spring Cloud 深度集成（注册中心、负载均衡、熔断） | 几乎没有服务治理 |
| 流模式 | 需自己设计 | 四种标准模式 | 无原生双向流（SSE/WebSocket 需另做） | 支持回调（对象引用级） |
| 契约演进 | 自己保证 | Protobuf schema 强约束 | 弱约束（靠接口版本 + 文档） | 极差（serialVersionUID 强耦合） |
| 调试 | 二进制协议需专用工具 | grpcurl 反射、生态工具 | 极简单（curl 就能调） | 困难（二进制 JRMP + Java 序列化） |
| 性能 | 高（紧凑帧 + 长连接） | 高（HTTP/2 多路复用 + Protobuf） | 中（JSON 体积大、HTTP/1.1 队头阻塞） | 中低（Java 原生序列化开销大） |
| 适合场景 | 学习、特殊协议需求、极致定制 | 跨语言、流式、大规模微服务 | Spring Cloud 技术栈、快速开发、对外 REST | 维护老 Java EE 系统 |

### 8.2 选型建议

**优先选 gRPC**，如果：

- 多语言混合技术栈
- 需要流式通信
- 需要高性能与强契约（Protobuf schema）
- 需要成熟的生态（服务网格、网关、可观测性）

**优先选 OpenFeign**，如果：

- 团队已经是 Spring Boot / Spring Cloud 技术栈
- 服务间调用以简单的 CRUD / 查询为主，不需要流式
- 追求开发效率和调试便利（一个注解接口，curl 可直接验证）
- 服务本身对外暴露的就是 REST，Feign 可以复用同一套契约

**考虑手写/自研**，如果：

- 纯 JVM 且有特殊协议需求（如兼容既有私有协议）
- 极致的性能定制（如特定场景零拷贝）
- 教学/研究目的，想彻底理解 RPC 原理

**重要提醒**：自研 RPC 的隐性成本远超想象。服务治理、可观测性、多语言 SDK、版本兼容、文档……这些工作量往往是"写个 Netty 服务端"的十倍。生产选型要诚实评估团队能力。

---

<a id="9"></a>

## 9. 生产落地：性能调优、可观测性与典型踩坑

### 9.1 性能调优清单

**Netty 层**：

1. 开启池化 ByteBuf（Netty 4 默认），减少 GC。
2. 合理设置 `SO_BACKLOG`、`SO_KEEPALIVE`、`TCP_NODELAY`。
3. EventLoop 线程数 = CPU 核数 × 2（默认），不要盲目调大。
4. 业务线程池与 IO 线程池隔离，队列有界。
5. 大包压缩：设阈值（如 > 1KB 才压缩），小包压缩反而更慢。

**序列化层**：

1. JSON 用 Jackson 的 `ObjectMapper` 单例复用（线程安全），不要每次 new。
2. Protobuf 用生成类的 `toByteArray()`，避免中间对象。
3. DTO 尽量扁平，避免深层嵌套和大量小对象。

**连接层**：

1. 长连接复用，不要每次调用新建连接（三次握手 + 慢启动开销大）。
2. 心跳间隔要大于 TCP 超时，小于业务感知阈值（通常 15-30 秒）。
3. 连接数控制：每实例一条长连接通常够用，高并发场景考虑连接池。

### 9.2 可观测性三要素

**日志**：每个请求要有贯穿的 traceId。我们的 gRPC 拦截器把 traceId 放进 `Context`，手写 RPC 可以放在请求头。

**指标**：至少监控这四个黄金信号：

- **延迟**：P50/P95/P99，不是平均值（平均值会掩盖长尾）。
- **流量**：QPS。
- **错误率**：按错误类型分类（超时、业务异常、序列化失败）。
- **饱和度**：线程池队列长度、连接池使用率。

**追踪**：OpenTelemetry / SkyWalking，跨服务串联调用链。

### 9.3 十个典型踩坑

1. **忘记 onCompleted()**：gRPC 流不结束，客户端阻塞到超时。
2. **业务阻塞 IO 线程**：Netty EventLoop 里做数据库查询，整个服务卡死。
3. **无界队列 OOM**：线程池队列不设上限，流量洪峰时堆积。
4. **盲目重试非幂等操作**：重复扣款。
5. **没有超时**：一个下游卡住，全链路雪崩。
6. **泛型反序列化成 Map**：`List<User>` 变 `List<LinkedHashMap>`。
7. **迟到响应污染**：超时后返回的响应错误完成新请求。
8. **协议演进没留版本号**：改了字段后新旧版本互不兼容。
9. **注册中心当强一致用**：网络分区时误删健康实例。
10. **ByteBuf 内存泄漏**：忘记 release，堆外内存耗尽。

---

<a id="10"></a>

## 10. 附录：验证环境与完整运行记录

### 10.1 验证环境

```
OS:          Kylin Linux Advanced Server V10 (Lance)
Kernel:      4.19.90-52.70.v2207.ky10.x86_64
JDK:         21.0.2 (Oracle)
Maven:       3.9.9
CPU/Mem:     4 cores / 10 GiB
Netty:       4.1.115.Final
gRPC:        1.68.1
Protobuf:    3.25.5
Spring Boot: 3.2.5
Spring Cloud:2023.0.1 (OpenFeign 4.1.1)
OpenSSL:     1.1.1f
```

### 10.2 完整测试记录

执行 `mvn clean test`，全部 20 个测试通过（`Failures: 0, Errors: 0`）：

```
Tests run: 3, Failures: 0, Errors: 0 -- FrameCodecTest
       （粘包、半包、两帧合并三种场景）
Tests run: 6, Failures: 0, Errors: 0 -- SerializerTest
       （JDK/JSON/Protobuf 三种序列化 + 泛型还原）
Tests run: 5, Failures: 0, Errors: 0 -- GrpcEndToEndTest
       （四种流模式 + 错误传播 + Deadline）
Tests run: 4, Failures: 0, Errors: 0 -- RpcEndToEndTest
       （真实 Netty 服务端/客户端 + 泛型返回 + 异常传播）
Tests run: 1, Failures: 0, Errors: 0 -- FeignIntegrationTest
       （真实 HTTP：GET/POST + 404/500 错误解码 + traceId 透传）
Tests run: 1, Failures: 0, Errors: 0 -- RmiIntegrationTest
       （Registry + 导出对象 + Stub 调用 + 异常传播 + 分布式回调）
```

> 说明：早期版本记录为 27 个测试，是统计口径包含了重复运行的中间态；以当前 `mvn clean test` 的实际 surefire 报告（20 个）为准。

### 10.3 跨进程 RPC 运行记录

Provider 与 Consumer 是两个独立 JVM 进程，通过真实 TCP 通信：

```
=== 启动 Provider (port 18080) ===
Provider 就绪

=== 运行 Consumer ===
hello    = Hello, gRPC & Netty!
add      = 579
getUser  = User{id=2, name='李四', age=35}
listUsers= 2 -> [User{id=1, name='张三', age=28}, User{id=2, name='李四', age=35}]
CONSUMER_DONE

=== Provider 日志 ===
服务注册: com.demo.rpc.app.api.UserService -> 0.0.0.0:18080
RPC 服务已启动: 0.0.0.0:18080, 暴露服务=[com.demo.rpc.app.api.UserService]
```

### 10.4 gRPC 四种模式运行记录

```
gRPC 服务启动: port=19090, services=3

--- 1) Unary RPC ---
GetFeature -> Patriot's Grove

--- 2) Server Streaming ---
ListFeatures -> 3 条: [Patriot's Grove, Berkshire Valley Management Area, N observation point]

--- 3) Client Streaming ---
RecordRoute -> points=3, features=2

--- 4) Bidirectional Streaming ---
RouteChat -> 收到 3 条: [note-A, note-A, note-B]

--- 5) Deadline ---
Deadline 生效 = true

GRPC_DEMO_DONE
```

服务端拦截器日志显示 traceId 贯穿每次调用：

```
gRPC 调用: method=demo.grpc.RouteGuide/GetFeature, traceId=3ff27162..., status=OK, cost=10ms
```

### 10.5 OpenFeign 跨进程运行记录

Provider（Spring Boot REST）与 Consumer（Feign 代理）是两个独立 JVM，通过真实 HTTP 通信：

```text
=== 1) GET 单个用户 ===
getUser(1) = UserDto[id=1, name=张三, age=28]
=== 2) GET 用户列表 ===
listUsers = [UserDto[id=1, name=张三, age=28], UserDto[id=2, name=李四, age=35]]
=== 3) POST 创建用户 ===
createUser = UserDto[id=3, name=王五, age=40]
=== 4) ErrorDecoder 处理 500 ===
捕获预期异常: RemoteServiceException -> 远端服务错误 status=500
FEIGN_CONSUMER_DONE
```

Provider 日志证明 traceId 通过 RequestInterceptor 透传到了服务端：

```text
PROVIDER 收到 GET /users/1 traceId=5e5c70bab7374ee5b97b25ee0be733ac
PROVIDER 收到 GET /users traceId=29d98af95b4a41e4925a163d38f828b3
PROVIDER 收到 POST /users traceId=778680bd79f6499998d5823bcfde778e
```

### 10.6 gRPC TLS / mTLS 运行记录

```text
=== 1) 单向 TLS（客户端验证服务端）===
TLS 调用成功 -> Patriot's Grove

=== 2) mTLS（双向证书校验）===
mTLS 调用成功 -> Patriot's Grove

=== 3) 反向验证：mTLS 服务端拒绝无客户端证书 ===
按预期被拒绝: status=UNAVAILABLE

=== 4) 反向验证：客户端不信任服务端 CA ===
按预期被拒绝: status=UNAVAILABLE

GRPC_TLS_DEMO_DONE
```

### 10.7 RMI 跨进程运行记录

Registry 与服务端在同一进程，客户端是独立 JVM，通过 Stub 调用并触发反向回调：

```text
RMI_SERVER_READY port=11999 bound=UserService

=== 1) 基本调用 ===
hello = Hello, RMI! (from Java RMI)
getUser(1) = User{id=1, name='张三', age=28}

=== 2) 泛型返回（Serializable 对象列表）===
listUsers = [User{id=1, name='张三', age=28}, User{id=2, name='李四', age=35}]

=== 3) 异常传播 ===
捕获预期异常: ServerException -> RemoteException occurred in server thread;
nested exception is: java.rmi.RemoteException: 服务端模拟异常: RMI 异常跨网络传播

=== 4) 分布式回调（服务端反向调用客户端）===
RMI 客户端: 回调对象已导出
RMI 回调到达客户端: User{id=3, name='王五', age=40}
createUser = User{id=3, name='王五', age=40}
RMI_CLIENT_DONE

=== Server 日志 ===
RMI 服务端: 已注册客户端回调，当前回调数=1
```

### 10.8 如何复现

```bash
# 1. 克隆仓库
git clone https://pa.master336.cn:3080/share/java-demo-rpc.git
cd java-demo-rpc

# 2. 编译 + 全部测试（需要 JDK 21 + Maven 3.9+）
mvn clean test

# 3. 跨进程手写 RPC 演示（两个终端）
mvn -DskipTests install
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt -pl rpc-app
CP="rpc-app/target/classes:$(cat /tmp/cp.txt)"
java -cp "$CP" com.demo.rpc.app.RpcProviderMain 18080 &
java -cp "$CP" com.demo.rpc.app.RpcConsumerMain 127.0.0.1:18080

# 4. gRPC 四种模式演示
CP="rpc-grpc/target/classes:$(cat /tmp/cp-grpc.txt)"
java -cp "$CP" com.demo.rpc.grpc.GrpcDemoMain 19090

# 5. OpenFeign 跨进程演示（两个终端）
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp-feign.txt -pl rpc-feign
CP="rpc-feign/target/classes:$(cat /tmp/cp-feign.txt)"
java -cp "$CP" com.demo.rpc.feign.FeignProviderApp --server.port=18082 &
java -cp "$CP" com.demo.rpc.feign.FeignConsumerApp --user.service.url=http://127.0.0.1:18082

# 6. gRPC TLS / mTLS 演示（先生成证书）
bash rpc-grpc/src/main/certs/generate-certs.sh /tmp/grpc-tls
CP="rpc-grpc/target/classes:$(cat /tmp/cp-grpc.txt)"
java -cp "$CP" com.demo.rpc.grpc.GrpcTlsDemoMain /tmp/grpc-tls

# 7. RMI 跨进程演示（两个终端，无需任何外部依赖）
mvn dependency:build-classpath -Dmdep.outputFile=/tmp/cp-rmi.txt -pl rpc-rmi
CP="rpc-rmi/target/classes:$(cat /tmp/cp-rmi.txt)"
java -cp "$CP" com.demo.rpc.rmi.server.RmiServerMain 11999 &
java -cp "$CP" com.demo.rpc.rmi.client.RmiClientMain 11999
```

---

<a id="11"></a>

## 11. OpenFeign：Spring Cloud 生态的声明式 HTTP 客户端

前面的章节分别从"字节级可控"（手写 Netty RPC）和"HTTP/2 强契约"（gRPC）两个角度剖析了 RPC。但在国内 Java 生态里，还有一个使用量极大的方案必须讲清楚——**OpenFeign**。

严格来说，OpenFeign 不是传统意义的 RPC 框架，而是**声明式 HTTP 客户端**：它让你写一个带 Spring MVC 注解的接口，就能像调用本地方法一样发起 HTTP 请求。它不发明新协议，核心价值在于**把 HTTP 调用的样板代码消灭掉**，并天然融入 Spring Cloud 的服务发现、负载均衡和熔断体系。

### 11.1 工作原理：又一个动态代理

有意思的是，OpenFeign 和我们在第 6 章手写的 RPC 客户端用了同一个核心技术——**JDK 动态代理**。区别只在于代理拦截后做什么：

```text
手写 RPC 代理：方法调用 → RpcRequest → 自定义二进制帧 → TCP
OpenFeign 代理：方法调用 → RequestTemplate → HTTP Request → HTTP/1.1
```

OpenFeign 启动时的完整链路：

```text
1. @EnableFeignClients 触发包扫描，找到所有 @FeignClient 接口
   ↓
2. 为每个接口注册 FeignClientFactoryBean
   ↓
3. 工厂 bean 构建 Feign 实例：
   - SpringMvcContract：解析 @GetMapping / @PathVariable / @RequestBody
   - Encoder / Decoder：对象 ↔ JSON（默认 Jackson）
   - Client：真正发请求的实现（默认 HttpURLConnection，可换 OkHttp / Apache HC5）
   - Retryer / ErrorDecoder / RequestInterceptor：横切能力
   ↓
4. 生成 JDK 动态代理对象注入 Spring 容器
   ↓
5. 调用接口方法 → 代理拦截 → 构造 RequestTemplate → 填参数 → 发 HTTP → 解码响应
```

所以理解第 6 章的动态代理，就等于理解了 OpenFeign 的一半。

### 11.2 最小可运行代码：接口即契约

服务端就是一个普通的 Spring Boot REST Controller：

```java
// FeignProviderApp.java（节选）
@SpringBootApplication
@RestController
public class FeignProviderApp {
    private static final Map<Long, UserDto> USERS = new ConcurrentHashMap<>();

    @GetMapping("/users/{id}")
    public UserDto getUser(@PathVariable("id") long id,
                           @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        log.info("PROVIDER 收到 GET /users/{} traceId={}", id, traceId);
        UserDto user = USERS.get(id);
        if (user == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "user not found: " + id);
        }
        return user;
    }
}
```

客户端只有一个接口，没有任何实现：

```java
// UserClient.java
@FeignClient(
        name = "user-service",
        url = "${user.service.url:http://127.0.0.1:18082}",
        configuration = FeignConfig.class
)
public interface UserClient {
    @GetMapping("/users/{id}")
    UserDto getUser(@PathVariable("id") long id);

    @GetMapping("/users")
    List<UserDto> listUsers();

    @PostMapping("/users")
    UserDto createUser(@RequestBody UserDto user);

    @GetMapping("/boom")
    String boom();
}
```

调用方直接注入使用：

```java
UserClient client = ctx.getBean(UserClient.class);
UserDto user = client.getUser(1L);        // 发起 GET http://.../users/1
List<UserDto> users = client.listUsers(); // 发起 GET http://.../users
```

**注意 `@PathVariable` 必须显式写名字**（`@PathVariable("id")`）。如果只写 `@PathVariable long id`，在没有 `-parameters` 编译参数时，Spring 无法从字节码反射出参数名，服务端会报 `Name for argument of type [long] not specified`。这是我们在验证中真实踩到的坑。

### 11.3 三大横切能力：超时、重试、链路透传

**（1）超时：必须配置，且要小于上游的 Deadline**

```properties
# application.properties
spring.cloud.openfeign.client.config.default.connect-timeout=2000
spring.cloud.openfeign.client.config.default.read-timeout=1000
```

OpenFeign 的默认超时是"连接 10 秒 / 读取 60 秒"——对微服务来说太长了。一个下游卡住 60 秒，上游线程池会被迅速打满。我们的配置把读取超时压到 1 秒，让失败快速暴露。

**（2）重试：默认 Retryer 会重试 POST，这是事故源**

Feign 默认的 `Retryer.Default` 不区分 HTTP 方法，连接失败时对 POST 也会重试。如果第一次请求其实已经在服务端创建了订单，只是响应丢了，重试就会创建第二笔订单。

我们实现了"只对 GET 重试"的安全重试器：

```java
// SafeRetryer.java
public class SafeRetryer implements Retryer {
    private final Retryer delegate = new Retryer.Default(50, 200, 2);

    @Override
    public void continueOrPropagate(RetryableException e) {
        if (!"GET".equalsIgnoreCase(e.request().httpMethod().name())) {
            throw e; // 非幂等方法不重试
        }
        delegate.continueOrPropagate(e);
    }

    @Override
    public Retryer clone() { return new SafeRetryer(); }
}
```

这和手写 RPC 里的 `@Idempotent` 注解是完全相同的工程原则：**重试的前提是幂等**。

**（3）链路透传：RequestInterceptor 注入 traceId**

```java
// TraceRequestInterceptor.java
public class TraceRequestInterceptor implements RequestInterceptor {
    @Override
    public void apply(RequestTemplate template) {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        template.header("X-Trace-Id", traceId);
    }
}
```

服务端 Controller 用 `@RequestHeader("X-Trace-Id")` 接收，就能把同一条调用链上的日志串起来。作用等价于 gRPC 的 Metadata 拦截器（第 7.3 节）和手写 RPC 的帧头扩展字段。

### 11.4 ErrorDecoder：把状态码变成业务异常

默认的 `ErrorDecoder` 只会抛 `FeignException`，调用方难以区分"资源不存在"和"系统故障"。我们按状态码分类：

```java
// FeignErrorDecoder.java（节选）
@Override
public Exception decode(String methodKey, Response response) {
    String body = readBody(response);
    log.warn("Feign 调用失败: method={}, status={}, body={}", methodKey, response.status(), body);

    if (response.status() == 404) {
        return new ResourceNotFoundException("资源不存在: " + response.request().url());
    }
    if (response.status() >= 500) {
        return new RemoteServiceException(response.status(), body);
    }
    return delegate.decode(methodKey, response);
}
```

调用方可以按异常类型分别处理：`ResourceNotFoundException` 返回空结果，`RemoteServiceException` 触发告警——而不需要去解析 HTTP 状态码字符串。

### 11.5 连接池：别用默认的 HttpURLConnection

Feign 默认的 `Client.Default` 基于 `HttpURLConnection`，没有连接池，每次调用都要新建 TCP 连接。生产必须替换：

```xml
<!-- pom.xml -->
<dependency>
    <groupId>io.github.openfeign</groupId>
    <artifactId>feign-hc5</artifactId>
</dependency>
```

```properties
spring.cloud.openfeign.httpclient.hc5.enabled=true
spring.cloud.openfeign.httpclient.hc5.max-connections-total=200
spring.cloud.openfeign.httpclient.hc5.max-connections-per-route=50
spring.cloud.openfeign.httpclient.hc5.time-to-live=60s
```

连接池的核心参数就三个：总连接上限、单路由上限、连接存活时间。单路由上限尤其重要——它防止某个慢服务把整个连接池占满。

### 11.6 与服务发现集成

本文演示用 `url = "${user.service.url}"` 直连，是为了让读者能在没有注册中心的机器上直接跑通。生产环境通常这样写：

```java
@FeignClient(name = "user-service", configuration = FeignConfig.class)
public interface UserClient { ... }
```

去掉 `url` 后，OpenFeign 会走 Spring Cloud LoadBalancer：把 `user-service` 当作服务名，从 Nacos/Eureka/Consul 拉取实例列表，按轮询策略选一个实例发起请求。此时 `name` 既是 Feign 客户端名，也是注册中心里的服务名。

### 11.7 OpenFeign 的四个典型坑

1. **`@PathVariable` 不写名字**：无 `-parameters` 编译时参数名丢失，服务端 500。
2. **默认 Retryer 重试 POST**：非幂等操作必须换成按方法判断的 Retryer。
3. **默认超时过长**（读 60 秒）：一定要显式配置，并小于上游 Deadline。
4. **404 被当作异常抛出**：这是 Feign 的设计（非 2xx 都进 ErrorDecoder），调用方要预期到，不能假设"只有网络错误才抛异常"。

### 11.8 验证结果

跨进程验证（Provider 与 Consumer 是两个独立 JVM，真实 HTTP 通信）：

```text
=== 1) GET 单个用户 ===
getUser(1) = UserDto[id=1, name=张三, age=28]
=== 2) GET 用户列表 ===
listUsers = [UserDto[id=1, name=张三, age=28], UserDto[id=2, name=李四, age=35]]
=== 3) POST 创建用户 ===
createUser = UserDto[id=3, name=王五, age=40]
=== 4) ErrorDecoder 处理 500 ===
捕获预期异常: RemoteServiceException
FEIGN_CONSUMER_DONE
```

Provider 日志证明 traceId 确实透传到了服务端：

```text
PROVIDER 收到 GET /users/1 traceId=5e5c70bab7374ee5b97b25ee0be733ac
PROVIDER 收到 GET /users traceId=29d98af95b4a41e4925a163d38f828b3
PROVIDER 收到 POST /users traceId=778680bd79f6499998d5823bcfde778e
```

---

<a id="12"></a>

## 12. gRPC TLS / mTLS：从证书生成到双向认证

第 7.6 节提到"生产必须配置 TLS"，但配置本身有不少细节坑。这一章把服务端、客户端、证书生成的完整可运行示例讲透。

### 12.1 三个必须先搞清楚的概念

| 概念 | 作用 | 常见误区 |
|---|---|---|
| **CA 证书** | 签名并信任服务端/客户端证书的"根" | 把服务端证书当 CA 用，客户端校验必然失败 |
| **SAN**（Subject Alternative Name） | 证书里声明的合法域名/IP | 只设 CN 不设 SAN，现代 TLS 会直接拒绝 |
| **私钥格式** | PKCS#1 (`BEGIN RSA PRIVATE KEY`) vs PKCS#8 (`BEGIN PRIVATE KEY`) | gRPC 的 Netty SSL 解析器要求 PKCS#8，用错会报 `algid parse error, not a sequence` |

**SAN 是最常见的坑**：客户端用 `localhost` 连接，证书里就必须有 `DNS:localhost`；用 `127.0.0.1` 连接，就必须有 `IP:127.0.0.1`。只写 `CN=localhost` 已经不够——Chrome、Java 等现代客户端都只看 SAN。

### 12.2 证书生成脚本（openssl）

```bash
# rpc-grpc/src/main/certs/generate-certs.sh（节选）

# 1) 自签 CA
openssl genrsa -out ca.key 2048
openssl req -x509 -new -nodes -key ca.key -sha256 -days 3650 \
  -out ca.crt -subj "/CN=Demo gRPC CA"

# 2) 服务端私钥 + CSR，注意 SAN
openssl genrsa -out server.key 2048
openssl req -new -key server.key -out server.csr -subj "/CN=localhost"
cat > server.ext <<'EOF'
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF

# 3) CA 签发服务端证书
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 3650 -sha256 -extfile server.ext

# 4) 客户端证书（mTLS 用），extendedKeyUsage=clientAuth
# ... 同理 ...

# 5) 关键：转成 PKCS#8（Netty SSL 要求）
for k in server.key client.key; do
  openssl pkcs8 -topk8 -nocrypt -in "$k" -out "$k.pk8"
  mv "$k.pk8" "$k"
done

# 6) 验证证书链
openssl verify -CAfile ca.crt server.crt
```

生产环境不要用自签 CA，用私有 CA（如 Vault / step-ca）或公共 CA；私钥不要提交到 Git 仓库，也不要在脚本里硬编码密码。

### 12.3 服务端：单向 TLS 与 mTLS 的配置差异

```java
// GrpcTlsServer.java（节选）
SslContextBuilder sslBuilder = GrpcSslContexts.forServer(serverCertChain, serverPrivateKey);
if (clientCa != null) {
    // mTLS：要求客户端提供证书，并用 clientCa 验证它
    sslBuilder.clientAuth(ClientAuth.REQUIRE).trustManager(clientCa);
} else {
    // 单向 TLS：服务端出示证书即可，不校验客户端
    sslBuilder.clientAuth(ClientAuth.NONE);
}
SslContext sslContext = sslBuilder.build();

NettyServerBuilder.forPort(port)
        .sslContext(sslContext)
        .addService(...)
        .build();
```

差异只有两行：传不传 `clientCa`，以及 `ClientAuth.NONE` 还是 `REQUIRE`。理解这一点，mTLS 就不再神秘。

### 12.4 客户端：信任服务端 + 可选出示自己的证书

```java
// GrpcTlsClient.java（节选）
SslContextBuilder sslBuilder = GrpcSslContexts.forClient().trustManager(serverCa);
if (clientCert != null && clientKey != null) {
    sslBuilder.keyManager(clientCert, clientKey);  // mTLS 时出示客户端证书
}
ManagedChannel channel = NettyChannelBuilder.forAddress(host, port)
        .sslContext(sslBuilder.build())
        .build();
```

`trustManager(serverCa)` 决定"相信谁签发的证书"，`keyManager(cert, key)` 决定"向对方出示什么证书"。客户端调用代码完全不变——TLS 对业务代码是透明的：

```java
Feature f = client.blockingStub()
        .withDeadlineAfter(3, TimeUnit.SECONDS)
        .getFeature(point);
```

### 12.5 四个验证场景（全部真实跑通）

我们设计了正向 + 反向共四个场景，确保 TLS 不是"假的"：

```text
=== 1) 单向 TLS（客户端验证服务端）===
TLS 调用成功 -> Patriot's Grove

=== 2) mTLS（双向证书校验）===
mTLS 调用成功 -> Patriot's Grove

=== 3) 反向验证：mTLS 服务端拒绝无客户端证书 ===
按预期被拒绝: status=UNAVAILABLE

=== 4) 反向验证：客户端不信任服务端 CA ===
按预期被拒绝: status=UNAVAILABLE

GRPC_TLS_DEMO_DONE
```

场景 3 和 4 是关键的**负向验证**：如果只跑场景 1、2，你无法确认服务端真的在校验客户端证书、客户端真的在校验服务端证书。只有"该失败时确实失败"，才能证明 TLS 配置生效。

### 12.6 生产环境的额外考虑

- **证书轮换**：证书有有效期，要做到不重启轮换，需要监听证书文件变更并重建 `SslContext`，或用支持热加载的证书管理服务。
- **证书吊销**：mTLS 下客户端证书泄露怎么办？需要 CRL / OCSP 或短有效期证书（如 1 小时）。
- **密钥保护**：生产私钥应放在 KMS / HSM / Secret Manager，不要落在容器镜像里。
- **明文只允许开发环境**：`plaintext` 模式（第 7 章演示用）仅限内网开发调试，任何跨机房/公网调用必须 TLS。
- **TLS 版本与 cipher suite**：Netty 默认已禁用 TLS 1.0/1.1，生产建议显式限制 TLS 1.2+ 并禁用弱 cipher。

---

<a id="13"></a>

## 13. RMI：Java 原生的分布式对象调用

在讨论了手写 RPC、gRPC、OpenFeign 之后，还有一个"活化石"级别但依然值得懂的方案——**RMI（Remote Method Invocation）**。它从 Java 1.1 就存在，比 Web Service、gRPC 都早得多，是 Java 官方给出的第一个"远程调用"标准答案。今天生产环境很少新用 RMI，但维护老系统、理解分布式对象模型，都绕不开它。

### 13.1 RMI 的定位：传输的是"对象引用"

前面三种方案的通信模型是：

- 手写 RPC：传自定义协议帧（字节）
- gRPC：传 Protobuf 消息（schema 约束的字节）
- OpenFeign：传 HTTP 请求（JSON 文本）

RMI 的模型完全不同：**传的是 Java 对象的引用和序列化对象图**。它的目标是"让一个 JVM 里的对象，像本地对象一样被另一个 JVM 调用"——注意是"对象"，不是"函数"或"消息"。

四个核心角色：

| 角色 | 作用 |
|---|---|
| **Remote 接口** | 契约：声明哪些方法可以远程调用，方法必须 `throws RemoteException` |
| **远程对象实现** | 继承 `UnicastRemoteObject` 完成"导出"（export），由 RMI 运行时分配监听端口 |
| **Stub / Skeleton** | Stub 是客户端的远程对象代理，Skeleton 是服务端的分发器（现代 JDK 已合并到 Stub 中） |
| **Registry** | 注册表：名字 → Stub 的"电话簿"，默认端口 1099，本文用 11999 避免冲突 |

底层协议是 **JRMP**（Java Remote Method Protocol），是 Java 专有的；历史上还有 RMI-IIOP 用于 CORBA 互操作，但现在基本 retired。

### 13.2 一次 RMI 调用的完整链路

```text
1. 服务端：new UserServiceImpl() → UnicastRemoteObject 构造时导出对象
   （RMI 运行时分配一个匿名端口，开始监听 JRMP 连接）
   ↓
2. 服务端：registry.rebind("UserService", service)
   （把对象的 Stub 注册到 Registry）
   ↓
3. 客户端：registry.lookup("UserService") → 拿到 Stub 对象
   ↓
4. 客户端：stub.getUser(1L)
   ↓
5. Stub 把方法名 + 参数序列化，通过 JRMP 发给服务端
   ↓
6. 服务端 RMI 运行时反序列化 → 反射调用真实对象的 getUser(1L)
   ↓
7. 服务端把返回的 User 对象序列化回传
   ↓
8. 客户端 Stub 反序列化 → 得到 User 对象 → 像本地调用一样返回
```

**关键点**：Stub 是"远程对象的本地代理"——这个思想和第 6 章手写 RPC 的动态代理、第 11 章 OpenFeign 的Feign代理完全同源。三种代理的区别只是"代理拦截后做什么"：

| 方案 | 代理拦截后生成 |
|---|---|
| 手写 RPC | 自定义二进制协议帧 |
| OpenFeign | HTTP Request |
| RMI | JRMP 远程方法调用消息 |

### 13.3 最小可运行代码

**（1）Remote 接口：契约必须继承 `java.rmi.Remote`**

```java
public interface UserServiceRemote extends Remote {
    String hello(String name) throws RemoteException;
    User getUser(long id) throws RemoteException;
    List<User> listUsers() throws RemoteException;
    User createUser(User user) throws RemoteException;
    void fail() throws RemoteException;
    void registerCallback(UserCallback callback) throws RemoteException;
}
```

**每个方法都必须声明 `throws RemoteException`**——这是 RMI 强制的，提醒调用方"这是一次可能失败的网络调用"。相比之下，gRPC/OpenFeign 把网络失败包装成运行时异常，接口上看不出来。

**（2）DTO 必须实现 Serializable**

```java
public record User(long id, String name, int age) implements Serializable {
    private static final long serialVersionUID = 1L;
}
```

`serialVersionUID` 必须显式声明并保持稳定——双端类版本不一致会直接 `InvalidClassException`。这是 RMI 版本演进最大的痛点。

**（3）服务端：导出对象 + 绑到 Registry**

```java
Registry registry = LocateRegistry.createRegistry(11999);
UserServiceRemote service = new UserServiceImpl(); // 构造时已 export
registry.rebind("UserService", service);
```

**（4）客户端：查名 → 拿 Stub → 调用**

```java
Registry registry = LocateRegistry.getRegistry("127.0.0.1", 11999);
UserServiceRemote service = (UserServiceRemote) registry.lookup("UserService");
User user = service.getUser(1L);   // 看起来像本地调用，实际是网络请求
```

### 13.4 RMI 独有的能力：分布式回调

这是 RMI 最有特色、也是其他三种方案都不直接具备的能力：**服务端可以拿到客户端对象的引用，反向调用客户端的方法**。

客户端实现一个 Remote 接口并导出自己的对象：

```java
public class UserCallbackImpl extends UnicastRemoteObject implements UserCallback {
    public UserCallbackImpl() throws RemoteException { super(); }

    @Override
    public void onUserCreated(User user) {
        System.out.println("RMI 回调到达客户端: " + user);
    }
}
```

把它作为普通方法参数传给服务端：

```java
UserCallback callback = new UserCallbackImpl();
service.registerCallback(callback);
service.createUser(new User(0L, "王五", 40));
```

服务端拿到的是回调对象的 **Stub**（不是对象本体），创建用户后反向调用：

```java
for (UserCallback callback : callbacks) {
    callback.onUserCreated(created);  // 这是跨网络打回客户端的调用
}
```

**与 gRPC 双向流的区别**：gRPC 的双向流是"消息通道"，双方往流里写消息；RMI 的回调是"对象引用传递"，服务端持有客户端对象的代理。前者更松耦合、跨语言；后者更接近本地对象编程模型，但把双端牢牢绑死在 Java 类型上。

### 13.5 RMI 的局限：为什么生产很少新用

1. **Java-only**：没有语言中立 schema，Remote 接口是普通 `.java` 文件，Go/Python/Node 无法直接消费。
2. **序列化强耦合**：双端必须有完全相同的类（包名、`serialVersionUID`、字段结构）。改一个字段就可能 `InvalidClassException`，演进成本极高。
3. **防火墙不友好**：`UnicastRemoteObject` 在匿名端口监听，Registry 只固定了 1099。穿越防火墙要额外配置 `java.rmi.server.hostname` 和端口范围，运维很痛。
4. **安全风险**：Java 原生反序列化是历史重灾区（反序列化漏洞可导致远程代码执行）。JEP 290 引入了反序列化过滤器，但配置不当依然危险。
5. **性能一般**：Java 原生序列化体积大、速度慢，不如 Protobuf；也没有 HTTP/2 多路复用。
6. **缺乏服务治理**：没有标准的服务发现健康检查、熔断、负载均衡、链路追踪，都要自己建。
7. **生态与维护**：现代 JDK 已弃用 SecurityManager（JEP 411），大量老 RMI 安全配置失效；框架生态远不如 gRPC / Spring Cloud 活跃。

### 13.6 验证结果

集成测试（Registry + 导出对象 + Stub 调用 + 异常 + 回调）通过。跨进程双 JVM 运行记录：

```text
=== 1) 基本调用 ===
hello = Hello, RMI! (from Java RMI)
getUser(1) = User{id=1, name='张三', age=28}

=== 2) 泛型返回（Serializable 对象列表）===
listUsers = [User{id=1, name='张三', age=28}, User{id=2, name='李四', age=35}]

=== 3) 异常传播 ===
捕获预期异常: ServerException -> RemoteException occurred in server thread;
nested exception is: java.rmi.RemoteException: 服务端模拟异常: RMI 异常跨网络传播

=== 4) 分布式回调（服务端反向调用客户端）===
RMI 客户端: 回调对象已导出
RMI 回调到达客户端: User{id=3, name='王五', age=40}
createUser = User{id=3, name=王五, age=40}
RMI_CLIENT_DONE

=== Server 日志 ===
RMI 服务端: 已注册客户端回调，当前回调数=1
```

注意异常传播的细节：客户端拿到的是 `ServerException`（`RemoteException` 的子类），内部嵌套了服务端抛出的 `RemoteException`。RMI 会保留服务端异常的类型与 message，但堆栈是服务端的——排查问题时要看服务端日志。

### 13.7 什么时候还会遇到 RMI

- 维护金融、电信等领域的老 Java EE 系统（EJB 远程调用底层就是 RMI）
- 阅读 Hadoop 等老牌分布式框架的源码（其 RPC 机制与 RMI 思路相近）
- 理解"分布式对象"这一历史范式——它直接影响了后来的 CORBA、DCOM 乃至今天的 RPC 设计

**结论**：新项目基本不该选 RMI；但作为 Java 工程师，知道它是什么、为什么被取代，比只会用新框架更重要。

### 13.8 四种方案总览

| 维度 | 手写 Netty RPC | gRPC | OpenFeign | Java RMI |
|---|---|---|---|---|
| 通信模型 | 自定义二进制帧 | HTTP/2 + Protobuf | HTTP/1.1 + JSON | JRMP + Java 序列化 |
| 跨语言 | 需各语言重写 | 天然支持 | 差（Spring 生态） | 不支持（Java-only） |
| 契约形式 | 自定义协议 | .proto schema | Java 接口 + 注解 | Remote 接口 + Serializable |
| 版本演进 | 自己保证 | schema 兼容规则 | 弱约束 | 极差（serialVersionUID 强耦合） |
| 流模式 | 需自己设计 | 四种标准模式 | 无原生双向流 | 支持回调（对象引用级） |
| 性能 | 高 | 高 | 中 | 中低（Java 序列化） |
| 服务治理 | 自己建 | 生态成熟 | Spring Cloud 集成 | 几乎没有 |
| 生产推荐度 | 特殊场景 | ★★★★★ | ★★★★（Spring 栈） | ★（仅维护老系统） |

---

## 结语

RPC 看似只是"远程调用函数"，实则牵涉网络编程、并发、序列化、分布式系统的一致性等诸多领域。本文从最基础的 Socket/Reactor 模型出发，手写了一个完整的 Netty RPC 框架，再对照 gRPC、OpenFeign 与 RMI 三条路径，把四种方案都走了一遍——包括它们各自的底层原理、可运行代码和真实验证结果。

核心 takeaway：

1. **理解协议帧 + 请求 ID + 长连接复用**，就理解了 RPC 传输层的骨架。
2. **粘包拆包、泛型反序列化、迟到响应**是手写 RPC 的三个经典坑。
3. **重试必须建立在幂等性之上**——无论是手写 RPC 的 `@Idempotent`，还是 OpenFeign 的按方法判断 Retryer，工程原则完全一致。
4. **Protobuf 的 schema 是约束也是优势**，它换来了跨语言和演进兼容性；OpenFeign 用注解换开发效率，代价是弱契约和 HTTP/1.1 的性能上限。
5. **动态代理是贯穿四种方案的主线**：手写 RPC、OpenFeign、RMI 都在用代理，区别只在代理拦截后生成的是协议帧、HTTP 请求还是 JRMP 消息——理解这一点，它们就在认知上统一了。
6. **RMI 的价值在于"分布式对象"这个历史范式**：它证明了 Java 可以直接传输对象引用和对象图，但也因 Java-only、序列化强耦合、防火墙不友好而被现代框架取代。
7. **TLS 的正向验证不够，必须做负向验证**：证明"该失败时确实失败"，才能确认 mTLS 真的在校验客户端证书。
8. **超时、可观测性、资源边界**是生产落地的三道防线，不是可选项。

所有代码都在配套仓库中，经过麒麟 V10 + JDK 21 真实环境验证：20 个测试全部通过，手写 RPC / gRPC 四种流模式 / OpenFeign 跨进程调用 / TLS 与 mTLS 四个场景 / RMI 跨进程与回调全部真实跑通。建议读者先跑通测试，再逐层阅读源码，最后尝试自己扩展一个序列化器、负载均衡策略或 TLS 证书轮换机制——动手改一遍，理解会深很多。
