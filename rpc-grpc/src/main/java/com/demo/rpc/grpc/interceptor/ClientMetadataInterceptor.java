package com.demo.rpc.grpc.interceptor;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;

import java.util.UUID;

/** 客户端拦截器：注入 traceId、requestId、调用方标识等元数据。 */
public class ClientMetadataInterceptor implements ClientInterceptor {

    public static final Metadata.Key<String> TRACE_ID =
            Metadata.Key.of("x-trace-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> REQUEST_ID =
            Metadata.Key.of("x-request-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> CLIENT_NAME =
            Metadata.Key.of("x-client-name", Metadata.ASCII_STRING_MARSHALLER);

    private final String clientName;

    public ClientMetadataInterceptor(String clientName) {
        this.clientName = clientName;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(
                next.newCall(method, callOptions)) {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
                headers.put(TRACE_ID, UUID.randomUUID().toString().replace("-", ""));
                headers.put(REQUEST_ID, UUID.randomUUID().toString());
                headers.put(CLIENT_NAME, clientName);
                super.start(responseListener, headers);
            }
        };
    }
}
