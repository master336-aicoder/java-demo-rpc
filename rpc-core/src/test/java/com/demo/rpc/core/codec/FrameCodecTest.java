package com.demo.rpc.core.codec;

import com.demo.rpc.common.codec.LengthFieldResolver;
import com.demo.rpc.common.codec.RpcFrameDecoder;
import com.demo.rpc.common.codec.RpcFrameEncoder;
import com.demo.rpc.common.protocol.RpcFrame;
import com.demo.rpc.common.protocol.RpcProtocol;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 验证 TCP 粘包/半包处理：一帧拆成两次写、两帧合并一次写，解码器都应还原出正确帧。
 */
class FrameCodecTest {

    private EmbeddedChannel newChannel() {
        return new EmbeddedChannel(
                LengthFieldResolver.decoder(),
                new RpcFrameDecoder(),
                new RpcFrameEncoder());
    }

    @Test
    void encodeDecodeRoundTrip() {
        EmbeddedChannel channel = newChannel();
        byte[] body = "hello rpc".getBytes(StandardCharsets.UTF_8);
        RpcFrame frame = new RpcFrame(RpcProtocol.MessageType.REQUEST,
                RpcProtocol.Serializer.JSON, RpcProtocol.Compressor.NONE, 12345L, body);
        assertThat(channel.writeOutbound(frame)).isTrue();
        ByteBuf encoded = channel.readOutbound();
        assertThat(encoded.readableBytes()).isEqualTo(29); // 20 头 + 9 body

        assertThat(channel.writeInbound(encoded)).isTrue();
        RpcFrame decoded = channel.readInbound();
        assertThat(decoded.getRequestId()).isEqualTo(12345L);
        assertThat(decoded.getMessageType()).isEqualTo(RpcProtocol.MessageType.REQUEST);
        assertThat(new String(decoded.getBody(), StandardCharsets.UTF_8)).isEqualTo("hello rpc");
    }

    @Test
    void splitFrameShouldWaitForFullBody() {
        EmbeddedChannel channel = newChannel();
        byte[] body = "abcdefghij".getBytes(StandardCharsets.UTF_8);
        RpcFrame frame = new RpcFrame(RpcProtocol.MessageType.REQUEST,
                RpcProtocol.Serializer.JSON, RpcProtocol.Compressor.NONE, 1L, body);

        channel.writeOutbound(frame);
        ByteBuf full = channel.readOutbound();
        byte[] bytes = new byte[full.readableBytes()];
        full.readBytes(bytes);

        // 第一次只写 12 字节（不足 20 字节头），不应解码出帧
        ByteBuf part1 = Unpooled.wrappedBuffer(bytes, 0, 12);
        assertThat(Boolean.TRUE.equals(channel.writeInbound(part1))).isFalse();
        assertThat((Object) channel.readInbound()).isNull();

        // 写入剩余字节，应解码出完整帧
        ByteBuf part2 = Unpooled.wrappedBuffer(bytes, 12, bytes.length - 12);
        assertThat(Boolean.TRUE.equals(channel.writeInbound(part2))).isTrue();
        RpcFrame decoded = channel.readInbound();
        assertThat(new String(decoded.getBody(), StandardCharsets.UTF_8)).isEqualTo("abcdefghij");
    }

    @Test
    void twoFramesInOneBufferShouldDecodeSeparately() {
        EmbeddedChannel channel = newChannel();
        RpcFrame f1 = new RpcFrame(RpcProtocol.MessageType.REQUEST,
                RpcProtocol.Serializer.JSON, RpcProtocol.Compressor.NONE, 1L,
                "aaa".getBytes(StandardCharsets.UTF_8));
        RpcFrame f2 = new RpcFrame(RpcProtocol.MessageType.REQUEST,
                RpcProtocol.Serializer.JSON, RpcProtocol.Compressor.NONE, 2L,
                "bbbb".getBytes(StandardCharsets.UTF_8));
        channel.writeOutbound(f1);
        ByteBuf b1 = channel.readOutbound();
        channel.writeOutbound(f2);
        ByteBuf b2 = channel.readOutbound();

        ByteBuf combined = Unpooled.buffer();
        combined.writeBytes(b1).writeBytes(b2);
        channel.writeInbound(combined);

        List<Long> ids = new ArrayList<>();
        RpcFrame decoded;
        while ((decoded = channel.readInbound()) != null) {
            ids.add(decoded.getRequestId());
        }
        assertThat(ids).containsExactly(1L, 2L);
    }
}
