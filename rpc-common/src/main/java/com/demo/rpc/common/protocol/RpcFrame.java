package com.demo.rpc.common.protocol;

import com.demo.rpc.common.protocol.RpcProtocol.Compressor;
import com.demo.rpc.common.protocol.RpcProtocol.MessageType;
import com.demo.rpc.common.protocol.RpcProtocol.Serializer;

/** 一帧完整消息：帧头元数据 + 已序列化（可选压缩）的 body。 */
public class RpcFrame {

    private byte version;
    private MessageType messageType;
    private Serializer serializer;
    private Compressor compressor;
    private long requestId;
    private byte[] body;

    public RpcFrame() {
    }

    public RpcFrame(MessageType messageType, Serializer serializer, Compressor compressor,
                    long requestId, byte[] body) {
        this.version = RpcProtocol.VERSION_1;
        this.messageType = messageType;
        this.serializer = serializer;
        this.compressor = compressor;
        this.requestId = requestId;
        this.body = body;
    }

    public static RpcFrame heartbeat(long requestId) {
        return new RpcFrame(MessageType.HEARTBEAT, Serializer.JSON, Compressor.NONE, requestId, new byte[0]);
    }

    public static RpcFrame heartbeatAck(long requestId) {
        return new RpcFrame(MessageType.HEARTBEAT_ACK, Serializer.JSON, Compressor.NONE, requestId, new byte[0]);
    }

    public byte getVersion() {
        return version;
    }

    public void setVersion(byte version) {
        this.version = version;
    }

    public MessageType getMessageType() {
        return messageType;
    }

    public void setMessageType(MessageType messageType) {
        this.messageType = messageType;
    }

    public Serializer getSerializer() {
        return serializer;
    }

    public void setSerializer(Serializer serializer) {
        this.serializer = serializer;
    }

    public Compressor getCompressor() {
        return compressor;
    }

    public void setCompressor(Compressor compressor) {
        this.compressor = compressor;
    }

    public long getRequestId() {
        return requestId;
    }

    public void setRequestId(long requestId) {
        this.requestId = requestId;
    }

    public byte[] getBody() {
        return body;
    }

    public void setBody(byte[] body) {
        this.body = body;
    }
}
