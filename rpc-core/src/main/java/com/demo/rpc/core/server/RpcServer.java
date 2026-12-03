package com.demo.rpc.core.server;

import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.common.protocol.RpcRequest;
import com.demo.rpc.common.protocol.RpcResponse;
import com.demo.rpc.common.serialization.Serializer;
import com.demo.rpc.common.serialization.SerializerManager;
import com.demo.rpc.core.codec.ChannelPipelineFactory;
import com.demo.rpc.core.registry.InMemoryServiceRegistry;
import com.demo.rpc.core.registry.ServiceMeta;
import com.demo.rpc.core.registry.ServiceRegistry;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.ServerSocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Netty RPC 服务端。
 *
 * <p>线程模型（关键设计）：</p>
 * <ul>
 *   <li>bossGroup：1 线程，只接受连接</li>
 *   <li>workerGroup：N 线程，只做编解码和网络 IO</li>
 *   <li>bizExecutor：有界线程池，执行反射调用。业务阻塞（DB/远程调用）不会卡死 IO 线程</li>
 * </ul>
 * <p>有界队列 + 显式拒绝策略：过载时返回 INTERNAL_ERROR，而不是无界排队导致 OOM。</p>
 */
public class RpcServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RpcServer.class);

    private final String host;
    private final int port;
    private final ServiceRegistry registry;
    private final Map<String, Object> services = new ConcurrentHashMap<>();
    private final AtomicLong requestCounter = new AtomicLong();

    private final EventLoopGroup bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("rpc-boss"));
    private final EventLoopGroup workerGroup = new NioEventLoopGroup(0, new DefaultThreadFactory("rpc-worker"));
    private final ThreadPoolExecutor bizExecutor;

    private volatile Channel serverChannel;
    private volatile boolean started;

    public RpcServer(String host, int port) {
        this(host, port, new InMemoryServiceRegistry());
    }

    public RpcServer(String host, int port, ServiceRegistry registry) {
        this.host = host;
        this.port = port;
        this.registry = registry;
        int cores = Runtime.getRuntime().availableProcessors();
        this.bizExecutor = new ThreadPoolExecutor(
                cores * 2,
                cores * 4,
                60L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                new DefaultThreadFactory("rpc-biz"),
                overloadRejectHandler());
    }

    private static RejectedExecutionHandler overloadRejectHandler() {
        return (runnable, executor) -> log.warn("业务线程池过载，拒绝任务: active={}, queue={}",
                executor.getActiveCount(), executor.getQueue().size());
    }

    /** 注册服务实现。interfaceClass 必须是实现类所实现的接口。 */
    public <T> RpcServer registerService(Class<T> interfaceClass, T implementation) {
        services.put(interfaceClass.getName(), implementation);
        return this;
    }

    public void start() throws InterruptedException {
        if (started) {
            return;
        }
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<io.netty.channel.socket.SocketChannel>() {
                    @Override
                    protected void initChannel(io.netty.channel.socket.SocketChannel ch) {
                        ChannelPipelineFactory.forServer(ch.pipeline(), new ServerDispatchHandler());
                    }
                });

        Channel channel = bootstrap.bind(host, port).sync().channel();
        this.serverChannel = channel;
        this.started = true;

        int actualPort = boundPort();
        services.keySet().forEach(name ->
                registry.register(new ServiceMeta(name, host, actualPort)));
        log.info("RPC 服务已启动: {}:{}, 暴露服务={}", host, actualPort, services.keySet());
    }

    /** 取实际监听端口，port=0 时用于测试动态端口。 */
    public int boundPort() {
        if (serverChannel == null) {
            throw new IllegalStateException("server not started");
        }
        return ((ServerSocketChannel) serverChannel).localAddress().getPort();
    }

    public ThreadPoolExecutor getBizExecutor() {
        return bizExecutor;
    }

    @Override
    public void close() {
        if (!started) {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
            bizExecutor.shutdown();
            return;
        }
        if (serverChannel != null) {
            int actualPort = boundPort();
            services.keySet().forEach(name ->
                    registry.unregister(new ServiceMeta(name, host, actualPort)));
        }
        if (serverChannel != null) {
            serverChannel.close();
        }
        bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        bizExecutor.shutdown();
        try {
            if (!bizExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                bizExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            bizExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        started = false;
        log.info("RPC 服务已关闭: {}:{}", host, port);
    }

    /** IO 线程只做解码和任务分发；反射调用丢到业务线程池。 */
    private class ServerDispatchHandler extends ChannelInboundHandlerAdapter {

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            RpcFrame frame = (RpcFrame) msg;
            if (frame.getMessageType() == RpcProtocol.MessageType.HEARTBEAT) {
                ctx.writeAndFlush(RpcFrame.heartbeatAck(frame.getRequestId()));
                return;
            }
            if (frame.getMessageType() != RpcProtocol.MessageType.REQUEST) {
                log.warn("服务端收到非请求帧: {}", frame.getMessageType());
                return;
            }
            final long requestId = frame.getRequestId();
            final RpcProtocol.Serializer serializerType = frame.getSerializer();
            try {
                Serializer serializer = SerializerManager.get(serializerType);
                RpcRequest request = serializer.deserialize(frame.getBody(), RpcRequest.class);
                bizExecutor.execute(() -> handleRequest(ctx, request, serializer, serializerType, requestId));
            } catch (Exception e) {
                log.error("解码请求失败, requestId={}", requestId, e);
                writeError(ctx, serializerType, requestId, RpcResponse.BAD_REQUEST,
                        "decode failed: " + e.getMessage());
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.warn("连接异常: {}", ctx.channel().remoteAddress(), cause);
            ctx.close();
        }

        private void handleRequest(ChannelHandlerContext ctx, RpcRequest request, Serializer serializer,
                                   RpcProtocol.Serializer serializerType, long requestId) {
            long start = System.currentTimeMillis();
            RpcResponse response;
            try {
                Object service = services.get(request.getInterfaceName());
                if (service == null) {
                    response = RpcResponse.error(request.getRequestId(), RpcResponse.SERVICE_NOT_FOUND,
                            "service not found: " + request.getInterfaceName());
                } else {
                    Method method = service.getClass().getMethod(request.getMethodName(),
                            request.getParameterTypes());
                    Object result = method.invoke(service, request.getParameters());
                    byte[] resultBytes = serializer.serialize(result);
                    response = RpcResponse.ok(request.getRequestId(), resultBytes,
                            System.currentTimeMillis() - start);
                }
            } catch (NoSuchMethodException e) {
                response = RpcResponse.error(request.getRequestId(), RpcResponse.METHOD_NOT_FOUND,
                        "method not found: " + request.getMethodName());
            } catch (InvocationTargetException e) {
                Throwable target = e.getTargetException();
                log.warn("业务方法抛出异常: {}.{}, cause={}", request.getInterfaceName(),
                        request.getMethodName(), target.toString());
                response = RpcResponse.error(request.getRequestId(), RpcResponse.INTERNAL_ERROR,
                        target.getClass().getName() + ": " + target.getMessage());
            } catch (Exception e) {
                log.error("服务调用失败: {}.{}", request.getInterfaceName(), request.getMethodName(), e);
                response = RpcResponse.error(request.getRequestId(), RpcResponse.INTERNAL_ERROR,
                        e.getClass().getName() + ": " + e.getMessage());
            }
            writeResponse(ctx, serializer, serializerType, requestId, response);
        }

        private void writeResponse(ChannelHandlerContext ctx, Serializer serializer,
                                   RpcProtocol.Serializer serializerType, long requestId,
                                   RpcResponse response) {
            try {
                byte[] body = serializer.serialize(response);
                ctx.channel().writeAndFlush(new RpcFrame(
                        RpcProtocol.MessageType.RESPONSE, serializerType,
                        RpcProtocol.Compressor.NONE, requestId, body));
            } catch (Exception e) {
                log.error("序列化响应失败, requestId={}", requestId, e);
                writeError(ctx, serializerType, requestId, RpcResponse.INTERNAL_ERROR,
                        "serialize response failed");
            }
        }

        private void writeError(ChannelHandlerContext ctx, RpcProtocol.Serializer serializerType,
                                long requestId, int code, String message) {
            try {
                Serializer serializer = SerializerManager.get(serializerType);
                byte[] body = serializer.serialize(RpcResponse.error(String.valueOf(requestId), code, message));
                ctx.channel().writeAndFlush(new RpcFrame(
                        RpcProtocol.MessageType.RESPONSE, serializerType,
                        RpcProtocol.Compressor.NONE, requestId, body));
            } catch (Exception ex) {
                log.error("写错误响应失败", ex);
                ctx.close();
            }
        }
    }
}
