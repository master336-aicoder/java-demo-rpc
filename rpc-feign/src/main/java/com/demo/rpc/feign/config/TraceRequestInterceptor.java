package com.demo.rpc.feign.config;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;

/**
 * 每次调用注入 traceId 请求头，服务端可据此串联日志。
 * 对应手写 RPC 里的帧头扩展字段 / gRPC 的 Metadata 拦截器。
 */
public class TraceRequestInterceptor implements RequestInterceptor {

    private static final Logger log = LoggerFactory.getLogger(TraceRequestInterceptor.class);

    @Override
    public void apply(RequestTemplate template) {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        template.header("X-Trace-Id", traceId);
        log.debug("Feign 请求 {} {} traceId={}", template.method(), template.url(), traceId);
    }
}
