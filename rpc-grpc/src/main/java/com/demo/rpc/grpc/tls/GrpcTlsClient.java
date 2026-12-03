package com.demo.rpc.grpc.tls;

import com.demo.rpc.grpc.generated.RouteGuideGrpc;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * 支持 TLS / mTLS 的 gRPC 客户端。
 *
 * @param serverCa   信任的服务端 CA 证书（用于验证服务端）
 * @param clientCert 客户端证书（mTLS 时提供，可传 null）
 * @param clientKey  客户端私钥（mTLS 时提供，可传 null）
 */
public class GrpcTlsClient implements AutoCloseable {

    private final ManagedChannel channel;

    public GrpcTlsClient(String host, int port, File serverCa,
                         File clientCert, File clientKey) throws IOException {
        SslContextBuilder sslBuilder = GrpcSslContexts.forClient().trustManager(serverCa);
        if (clientCert != null && clientKey != null) {
            sslBuilder.keyManager(clientCert, clientKey);
        }
        SslContext sslContext = sslBuilder.build();
        this.channel = NettyChannelBuilder.forAddress(host, port)
                .sslContext(sslContext)
                .build();
    }

    public RouteGuideGrpc.RouteGuideBlockingStub blockingStub() {
        return RouteGuideGrpc.newBlockingStub(channel);
    }

    @Override
    public void close() {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
