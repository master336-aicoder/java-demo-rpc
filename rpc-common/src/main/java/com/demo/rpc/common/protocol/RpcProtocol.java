package com.demo.rpc.common.protocol;

/**
 * 自定义 RPC 二进制帧协议。
 *
 * <pre>
 * 偏移量  长度  字段           说明
 * 0       4     magic          魔数 0xCAFEBABE，快速识别非法包
 * 4       1     version        协议版本
 * 5       1     messageType    0=REQUEST 1=RESPONSE 2=HEARTBEAT 3=HEARTBEAT_ACK
 * 6       1     serializer     0=JDK 1=JSON 2=PROTOBUF
 * 7       1     compressor     0=NONE 1=GZIP
 * 8       8     requestId      请求唯一 ID，全双工复用连接的关键
 * 16      4     bodyLength     消息体长度（Netty LengthFieldBasedFrameDecoder 依赖此字段拆包）
 * 20      N     body           序列化后的消息体
 * </pre>
 *
 * 帧头固定 20 字节。长度字段放在固定偏移 16、占 4 字节，交给 Netty 的
 * LengthFieldBasedFrameDecoder 处理 TCP 粘包/半包，业务 handler 只拿完整帧。
 */
public final class RpcProtocol {

    public static final int MAGIC = 0xCAFE_BABE;
    public static final byte VERSION_1 = 1;
    public static final int HEADER_LENGTH = 20;

    private RpcProtocol() {
    }

    /** 消息类型 */
    public enum MessageType {
        REQUEST((byte) 0),
        RESPONSE((byte) 1),
        HEARTBEAT((byte) 2),
        HEARTBEAT_ACK((byte) 3);

        private final byte code;

        MessageType(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static MessageType of(byte code) {
            for (MessageType t : values()) {
                if (t.code == code) {
                    return t;
                }
            }
            throw new IllegalArgumentException("unknown message type: " + code);
        }
    }

    /** 序列化算法 */
    public enum Serializer {
        JDK((byte) 0),
        JSON((byte) 1),
        PROTOBUF((byte) 2);

        private final byte code;

        Serializer(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static Serializer of(byte code) {
            for (Serializer s : values()) {
                if (s.code == code) {
                    return s;
                }
            }
            throw new IllegalArgumentException("unknown serializer: " + code);
        }
    }

    /** 压缩算法 */
    public enum Compressor {
        NONE((byte) 0),
        GZIP((byte) 1);

        private final byte code;

        Compressor(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static Compressor of(byte code) {
            for (Compressor c : values()) {
                if (c.code == code) {
                    return c;
                }
            }
            throw new IllegalArgumentException("unknown compressor: " + code);
        }
    }
}
