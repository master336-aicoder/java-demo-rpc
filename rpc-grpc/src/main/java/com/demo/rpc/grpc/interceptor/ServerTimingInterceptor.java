package com.demo.rpc.grpc.interceptor;

import io.grpc.Context;
import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 服务端拦截器：记录耗时、状态码，并把 traceId 放入 Context 供业务代码读取。 */
public class ServerTimingInterceptor implements ServerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(ServerTimingInterceptor.class);

    public static final Context.Key<String> TRACE_ID = Context.key("traceId");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        String traceId = headers.get(ClientMetadataInterceptor.TRACE_ID);
        if (traceId == null) {
            traceId = "unknown";
        }
        final long start = System.nanoTime();
        final String finalTraceId = traceId;
        Context context = Context.current().withValue(TRACE_ID, traceId);

        ServerCall<ReqT, RespT> timedCall = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void close(Status status, Metadata trailers) {
                long costMs = (System.nanoTime() - start) / 1_000_000;
                log.info("gRPC 调用: method={}, traceId={}, status={}, cost={}ms",
                        call.getMethodDescriptor().getFullMethodName(), finalTraceId,
                        status.getCode(), costMs);
                trailers.put(Metadata.Key.of("x-server-cost-ms", Metadata.ASCII_STRING_MARSHALLER),
                        String.valueOf(costMs));
                super.close(status, trailers);
            }
        };
        return Contexts.interceptCall(context, timedCall, headers, next);
    }

    // 单独引入避免静态导入歧义
    private static final class Contexts {
        static <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                Context context, ServerCall<ReqT, RespT> call, Metadata headers,
                ServerCallHandler<ReqT, RespT> next) {
            return io.grpc.Contexts.interceptCall(context, call, headers, next);
        }
    }
}
