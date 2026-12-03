package com.demo.rpc.core.client;

/** 服务端返回业务错误时抛出的异常，code 对应 RpcResponse 的错误码。 */
public class RpcException extends RuntimeException {

    private final int code;

    public RpcException(int code, String message) {
        super(message);
        this.code = code;
    }

    public int getCode() {
        return code;
    }
}
