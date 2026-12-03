package com.demo.rpc.common.codec;

import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

/**
 * 入站帧解码器：校验魔数/版本，读出元数据与 body。
 * 依赖前置的 {@link io.netty.handler.codec.LengthFieldBasedFrameDecoder} 保证读到的是一个完整帧。
 */
public class RpcFrameDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < RpcProtocol.HEADER_LENGTH) {
            return;
        }
        in.markReaderIndex();
        int magic = in.readInt();
        if (magic != RpcProtocol.MAGIC) {
            in.resetReaderIndex();
            throw new IllegalArgumentException("非法 RPC 包: magic=" + Integer.toHexString(magic));
        }
        byte version = in.readByte();
        if (version != RpcProtocol.VERSION_1) {
            in.resetReaderIndex();
            throw new IllegalArgumentException("不支持的协议版本: " + version);
        }
        RpcProtocol.MessageType messageType = RpcProtocol.MessageType.of(in.readByte());
        RpcProtocol.Serializer serializer = RpcProtocol.Serializer.of(in.readByte());
        RpcProtocol.Compressor compressor = RpcProtocol.Compressor.of(in.readByte());
        long requestId = in.readLong();
        int bodyLength = in.readInt();
        if (bodyLength < 0 || bodyLength > 64 * 1024 * 1024) {
            in.resetReaderIndex();
            throw new IllegalArgumentException("非法 bodyLength: " + bodyLength);
        }
        if (in.readableBytes() < bodyLength) {
            in.resetReaderIndex();
            return;
        }
        byte[] body = new byte[bodyLength];
        in.readBytes(body);
        RpcFrame frame = new RpcFrame(messageType, serializer, compressor, requestId, body);
        frame.setVersion(version);
        out.add(frame);
    }
}
