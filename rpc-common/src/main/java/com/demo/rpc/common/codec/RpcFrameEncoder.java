package com.demo.rpc.common.codec;

import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * 出站编码器：把 RpcFrame 写成 20 字节头 + body。
 * 注意用 ByteBuf 池化分配，避免每个请求都 new byte[]。
 */
public class RpcFrameEncoder extends MessageToByteEncoder<RpcFrame> {

    @Override
    protected void encode(ChannelHandlerContext ctx, RpcFrame frame, ByteBuf out) {
        byte[] body = frame.getBody() == null ? new byte[0] : frame.getBody();
        out.writeInt(RpcProtocol.MAGIC)
                .writeByte(frame.getVersion())
                .writeByte(frame.getMessageType().code())
                .writeByte(frame.getSerializer().code())
                .writeByte(frame.getCompressor().code())
                .writeLong(frame.getRequestId())
                .writeInt(body.length)
                .writeBytes(body);
    }
}
