package com.demo.rpc.core.client;

import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.common.protocol.RpcRequest;
import com.demo.rpc.common.protocol.RpcResponse;
import com.demo.rpc.common.serialization.SerializerManager;
import com.demo.rpc.core.loadbalance.LoadBalancer;
import com.demo.rpc.core.loadbalance.RoundRobinLoadBalancer;
import com.demo.rpc.core.registry.ServiceDiscovery;
import com.demo.rpc.core.registry.ServiceMeta;
import io.netty.channel.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RPC 客户端：服务发现 -> 负载均衡 -> 序列化 -> 网络发送 -> 等待响应 -> 反序列化。
 *
 * <p>重试策略：仅当方法标注 {@link Idempotent} 且失败原因为连接/超时时才重试。
 * 非幂等操作（如 createOrder）绝不自动重试，避免重复扣款；这一条是生产事故的常见根因。</p>
 */
public class RpcClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RpcClient.class);

    private final ServiceDiscovery discovery;
    private final LoadBalancer loadBalancer;
    private final PendingCalls pendingCalls = new PendingCalls();
    private final ConnectionManager connectionManager;
    private final AtomicLong requestIdGenerator = new AtomicLong();

    private final RpcProtocol.Serializer serializerType;
    private final long timeoutMillis;
    private final int maxAttempts;

    public RpcClient(ServiceDiscovery discovery) {
        this(discovery, new RoundRobinLoadBalancer(), RpcProtocol.Serializer.JSON, 5000L, 2);
    }

    public RpcClient(ServiceDiscovery discovery, LoadBalancer loadBalancer,
                     RpcProtocol.Serializer serializerType, long timeoutMillis, int maxAttempts) {
        this.discovery = discovery;
        this.loadBalancer = loadBalancer;
        this.serializerType = serializerType;
        this.timeoutMillis = timeoutMillis;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.connectionManager = new ConnectionManager(pendingCalls, 3000);
    }

    /** 生成接口代理。 */
    @SuppressWarnings("unchecked")
    public <T> T getProxy(Class<T> interfaceClass) {
        return (T) Proxy.newProxyInstance(
                interfaceClass.getClassLoader(),
                new Class<?>[]{interfaceClass},
                (proxy, method, args) -> invoke(interfaceClass, method, args));
    }

    private Object invoke(Class<?> interfaceClass, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return method.invoke(this, args);
        }
        boolean idempotent = method.isAnnotationPresent(Idempotent.class);
        int attempts = idempotent ? maxAttempts : 1;
        Throwable lastError = null;

        for (int attempt = 1; attempt <= attempts; attempt++) {
            List<ServiceMeta> instances = discovery.discover(interfaceClass.getName());
            if (instances.isEmpty()) {
                lastError = new IllegalStateException("无可用服务实例: " + interfaceClass.getName());
                continue;
            }
            Object routeKey = args != null && args.length > 0 ? args[0] : null;
            ServiceMeta target = loadBalancer.select(interfaceClass.getName(), instances, routeKey);
            if (target == null) {
                lastError = new IllegalStateException("负载均衡未选出实例: " + interfaceClass.getName());
                continue;
            }
            try {
                return doInvoke(target.address(), interfaceClass, method, args);
            } catch (TimeoutException | java.io.IOException e) {
                lastError = e;
                connectionManager.invalidate(target.address());
                log.warn("调用失败（第 {}/{} 次）, target={}, method={}, cause={}",
                        attempt, attempts, target.address(), method.getName(), e.toString());
                if (attempt < attempts) {
                    TimeUnit.MILLISECONDS.sleep(50L * attempt);
                }
            } catch (ExecutionException e) {
                throw e.getCause() != null ? e.getCause() : e;
            }
        }
        if (lastError == null) {
            throw new IllegalStateException("RPC 调用失败");
        }
        // 动态代理只能抛接口声明的受检异常；统一包装为运行时 RpcException，避免 UndeclaredThrowableException
        if (lastError instanceof RuntimeException re) {
            throw re;
        }
        throw new RpcException(RpcResponse.TIMEOUT, "RPC 调用失败: " + lastError.toString());
    }

    private Object doInvoke(String address, Class<?> interfaceClass, Method method, Object[] args)
            throws InterruptedException, ExecutionException, TimeoutException, Exception {
        long frameId = requestIdGenerator.incrementAndGet();
        String requestId = UUID.randomUUID().toString();
        RpcRequest request = new RpcRequest(requestId, interfaceClass.getName(),
                method.getName(), method.getParameterTypes(), args);
        byte[] body = SerializerManager.get(serializerType).serialize(request);

        CompletableFuture<RpcResponse> future = pendingCalls.register(frameId, timeoutMillis);
        Channel channel = connectionManager.getOrConnect(address);
        channel.writeAndFlush(new RpcFrame(
                RpcProtocol.MessageType.REQUEST,
                serializerType,
                RpcProtocol.Compressor.NONE,
                frameId,
                body)).addListener(f -> {
            if (!f.isSuccess()) {
                future.completeExceptionally(new java.io.IOException("写入失败: " + address, f.cause()));
            }
        });

        RpcResponse response = future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        if (!response.isSuccess()) {
            throw new RpcException(response.getCode(), response.getMessage());
        }
        Type returnType = method.getGenericReturnType();
        return SerializerManager.get(serializerType).deserialize(response.getDataBytes(), returnType);
    }

    @Override
    public void close() {
        pendingCalls.close();
        connectionManager.close();
    }
}
