package com.demo.rpc.feign.config;

import feign.Response;
import feign.Util;
import feign.codec.ErrorDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * 自定义错误解码器：把 HTTP 状态码映射成有业务语义的异常。
 * 默认 ErrorDecoder 只抛 FeignException，调用方很难区分"业务错误"和"系统错误"。
 */
public class FeignErrorDecoder implements ErrorDecoder {

    private static final Logger log = LoggerFactory.getLogger(FeignErrorDecoder.class);
    private final ErrorDecoder delegate = new ErrorDecoder.Default();

    @Override
    public Exception decode(String methodKey, Response response) {
        String body = readBody(response);
        log.warn("Feign 调用失败: method={}, status={}, body={}", methodKey, response.status(), body);

        if (response.status() == 404) {
            return new ResourceNotFoundException("资源不存在: " + response.request().url());
        }
        if (response.status() >= 500) {
            return new RemoteServiceException(response.status(), body);
        }
        return delegate.decode(methodKey, response); // 4xx 等其余情况交给默认实现
    }

    private String readBody(Response response) {
        if (response.body() == null) {
            return "";
        }
        try {
            return Util.toString(response.body().asReader(StandardCharsets.UTF_8));
        } catch (IOException e) {
            return "<body 读取失败: " + e.getMessage() + ">";
        }
    }

    public static class ResourceNotFoundException extends RuntimeException {
        public ResourceNotFoundException(String message) { super(message); }
    }

    public static class RemoteServiceException extends RuntimeException {
        private final int status;
        public RemoteServiceException(int status, String body) {
            super("远端服务错误 status=" + status + ", body=" + body);
            this.status = status;
        }
        public int status() { return status; }
    }
}
