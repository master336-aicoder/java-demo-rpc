package com.demo.rpc.common.protocol;

import java.io.Serializable;
import java.util.Arrays;

/**
 * RPC 响应体。
 *
 * <p>关键设计：dataBytes 是<b>已经序列化好的返回结果</b>，而不是 Java 对象。
 * 原因：Object 经 JSON 反序列化只能得到 LinkedHashMap，无法还原方法的泛型返回类型
 * （如 List&lt;User&gt;）。把字节原样传回，由客户端按方法签名的 Type 二次反序列化，
 * 才能正确还原类型。</p>
 */
public class RpcResponse implements Serializable {

    private static final long serialVersionUID = 2L;

    public static final int SUCCESS = 0;
    public static final int SERVICE_NOT_FOUND = 1;
    public static final int METHOD_NOT_FOUND = 2;
    public static final int INTERNAL_ERROR = 3;
    public static final int TIMEOUT = 4;
    public static final int BAD_REQUEST = 5;

    private String requestId;
    private int code;
    private String message;
    private byte[] dataBytes;
    private long costMillis;

    public RpcResponse() {
    }

    public static RpcResponse ok(String requestId, byte[] dataBytes, long costMillis) {
        RpcResponse r = new RpcResponse();
        r.requestId = requestId;
        r.code = SUCCESS;
        r.dataBytes = dataBytes;
        r.costMillis = costMillis;
        return r;
    }

    public static RpcResponse error(String requestId, int code, String message) {
        RpcResponse r = new RpcResponse();
        r.requestId = requestId;
        r.code = code;
        r.message = message;
        r.dataBytes = new byte[0];
        return r;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public int getCode() {
        return code;
    }

    public void setCode(int code) {
        this.code = code;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public byte[] getDataBytes() {
        return dataBytes;
    }

    public void setDataBytes(byte[] dataBytes) {
        this.dataBytes = dataBytes;
    }

    public long getCostMillis() {
        return costMillis;
    }

    public void setCostMillis(long costMillis) {
        this.costMillis = costMillis;
    }

    @com.fasterxml.jackson.annotation.JsonIgnore
    public boolean isSuccess() {
        return code == SUCCESS;
    }

    @Override
    public String toString() {
        return "RpcResponse{" +
                "requestId='" + requestId + '\'' +
                ", code=" + code +
                ", message='" + message + '\'' +
                ", costMillis=" + costMillis +
                ", dataSize=" + (dataBytes == null ? 0 : dataBytes.length) +
                '}';
    }
}
