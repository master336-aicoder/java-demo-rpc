package com.demo.rpc.common.codec;

import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/**
 * 统一构造 LengthFieldBasedFrameDecoder。
 *
 * <p>本协议中帧头第 16 字节的 length 字段表示 <b>body 长度</b>（不是整帧长度）。
 * Netty 计算一帧总长的公式：</p>
 * <pre>
 *   frameLength = lengthFieldValue + lengthAdjustment + lengthFieldEndOffset
 *               = bodyLength      + 0                 + (16 + 4)
 *               = bodyLength + 20
 * </pre>
 * <p>initialBytesToStrip=0 表示保留完整帧（含 20 字节头），交给 {@link RpcFrameDecoder}
 * 解析元数据；这样业务 handler 能同时拿到 requestId 和序列化类型。</p>
 */
public final class LengthFieldResolver {

    public static final int MAX_FRAME_LENGTH = 64 * 1024 * 1024;

    private LengthFieldResolver() {
    }

    public static LengthFieldBasedFrameDecoder decoder() {
        return new LengthFieldBasedFrameDecoder(
                MAX_FRAME_LENGTH,
                16, // lengthFieldOffset：magic(4)+version(1)+type(1)+serializer(1)+compressor(1)+requestId(8)
                4,  // lengthFieldLength
                0,  // lengthAdjustment：length 字段值就是 body 长度
                0); // initialBytesToStrip：保留完整帧
    }
}
