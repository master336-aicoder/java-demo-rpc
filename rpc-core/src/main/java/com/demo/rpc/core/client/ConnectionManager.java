package com.demo.rpc.core.client;

import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.common.protocol.RpcResponse;
import com.demo.rpc.common.serialization.SerializerManager;
import com.demo.rpc.core.codec.ChannelPipelineFactory;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 连接管理器：每个远端地址维护一条 TCP 长连接，惰性创建、断线重连。
 *
 * <p>为什么每地址一条而不是每次调用新建：TCP 三次握手 + 慢启动在高 QPS 下开销显著，
 * 长连接 + 请求 ID 复用才能发挥 Netty 的异步能力。</p>
 */
public class ConnectionManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConnectionManager.class);

    private final Map<String, Channel> channels = new ConcurrentHashMap<>();
    private final Map<String, Bootstrap> bootstraps = new ConcurrentHashMap<>();
    private final PendingCalls pendingCalls;
    private final EventLoopGroup group = new NioEventLoopGroup(0, new DefaultThreadFactory("rpc-client-io"));
    private final AtomicLong heartbeatId = new AtomicLong();
    private final int connectTimeoutMillis;

    public ConnectionManager(PendingCalls pendingCalls, int connectTimeoutMillis) {
        this.pendingCalls = pendingCalls;
        this.connectTimeoutMillis = connectTimeoutMillis;
    }

    /** 获取连接；不存在则同步建立（connect().sync() 有超时保护）。 */
    public Channel getOrConnect(String address) throws InterruptedException {
        String[] parts = parseAddress(address);
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);
        Channel existing = channels.get(address);
        if (existing != null && existing.isActive()) {
            return existing;
        }
        synchronized (channels) {
            existing = channels.get(address);
            if (existing != null && existing.isActive()) {
                return existing;
            }
            Bootstrap bootstrap = bootstraps.computeIfAbsent(address, key -> new Bootstrap()
                    .group(group)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .option(ChannelOption.SO_KEEPALIVE, true)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMillis)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ChannelPipelineFactory.forClient(ch.pipeline(), new ClientResponseHandler(address));
                        }
                    }));
            Channel channel = bootstrap.connect(host, port).sync().channel();
            channels.put(address, channel);
            channel.closeFuture().addListener(future -> {
                if (channels.get(address) == channel) {
                    channels.remove(address);
                    log.warn("连接断开: {}", address);
                }
            });
            log.info("已连接 RPC 服务: {}", address);
            return channel;
        }
    }

    public void invalidate(String address) {
        Channel channel = channels.remove(address);
        if (channel != null) {
            channel.close();
        }
    }

    private static String[] parseAddress(String address) {
        int idx = address.lastIndexOf(':');
        if (idx <= 0 || idx == address.length() - 1) {
            throw new IllegalArgumentException("illegal address: " + address);
        }
        return new String[]{address.substring(0, idx), address.substring(idx + 1)};
    }

    private class ClientResponseHandler extends ChannelInboundHandlerAdapter {

        private final String address;

        private ClientResponseHandler(String address) {
            this.address = address;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            RpcFrame frame = (RpcFrame) msg;
            if (frame.getMessageType() == RpcProtocol.MessageType.HEARTBEAT_ACK) {
                return;
            }
            if (frame.getMessageType() != RpcProtocol.MessageType.RESPONSE) {
                log.warn("客户端收到未知帧: {} from {}", frame.getMessageType(), address);
                return;
            }
            try {
                RpcResponse response = SerializerManager.get(frame.getSerializer())
                        .deserialize(frame.getBody(), RpcResponse.class);
                if (!pendingCalls.complete(frame.getRequestId(), response)) {
                    log.debug("丢弃迟到响应: requestId={}", frame.getRequestId());
                }
            } catch (Exception e) {
                log.error("解码响应失败 from {}", address, e);
            }
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof IdleStateEvent event && event.state() == IdleState.WRITER_IDLE) {
                ctx.writeAndFlush(RpcFrame.heartbeat(heartbeatId.incrementAndGet()));
            } else {
                super.userEventTriggered(ctx, evt);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.warn("连接异常 {}：{}", address, cause.toString());
            ctx.close();
        }
    }

    @Override
    public void close() {
        channels.values().forEach(Channel::close);
        channels.clear();
        group.shutdownGracefully(0, 5, TimeUnit.SECONDS);
    }
}
