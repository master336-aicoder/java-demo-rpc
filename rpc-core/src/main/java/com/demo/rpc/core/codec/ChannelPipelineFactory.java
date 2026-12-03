package com.demo.rpc.core.codec;

import com.demo.rpc.common.codec.LengthFieldResolver;
import com.demo.rpc.common.codec.RpcFrameDecoder;
import com.demo.rpc.common.codec.RpcFrameEncoder;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.timeout.IdleStateHandler;

import java.util.concurrent.TimeUnit;

/** 统一组装 Netty pipeline：粘包拆包 -> 帧解码 -> 业务 handler -> 帧编码。 */
public final class ChannelPipelineFactory {

    public static final int READ_IDLE_SECONDS = 60;

    private ChannelPipelineFactory() {
    }

    /** 服务端：读空闲 60s 关闭连接（防止半开连接占用资源）。 */
    public static void forServer(ChannelPipeline pipeline, io.netty.channel.ChannelHandler handler) {
        pipeline.addLast("frameDecoder", LengthFieldResolver.decoder())
                .addLast("rpcDecoder", new RpcFrameDecoder())
                // 服务端在 60s 内没读到任何数据就关闭；客户端靠心跳保活
                .addLast("idle", new IdleStateHandler(READ_IDLE_SECONDS, 0, 0, TimeUnit.SECONDS))
                .addLast("rpcEncoder", new RpcFrameEncoder())
                .addLast("business", handler);
    }

    /** 客户端：写空闲 15s 发一次心跳，读空闲 60s 判定连接死亡。 */
    public static void forClient(ChannelPipeline pipeline, io.netty.channel.ChannelHandler handler) {
        pipeline.addLast("frameDecoder", LengthFieldResolver.decoder())
                .addLast("rpcDecoder", new RpcFrameDecoder())
                .addLast("idle", new IdleStateHandler(60, 15, 0, TimeUnit.SECONDS))
                .addLast("rpcEncoder", new RpcFrameEncoder())
                .addLast("business", handler);
    }
}
