package com.demo.rpc.grpc.tls;

import com.demo.rpc.grpc.interceptor.ServerTimingInterceptor;
import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * 支持 TLS / mTLS 的 gRPC 服务端。
 *
 * <p>单向 TLS：只配置服务端证书链 + 私钥，clientAuth=NONE。</p>
 * <p>双向 mTLS：额外配置 clientCa（信任的客户端 CA），clientAuth=REQUIRE。</p>
 */
public class GrpcTlsServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GrpcTlsServer.class);
    private final Server server;

    public GrpcTlsServer(int port, File serverCertChain, File serverPrivateKey,
                         File clientCa, BindableService... services) throws IOException {
        SslContextBuilder sslBuilder = GrpcSslContexts.forServer(serverCertChain, serverPrivateKey);
        if (clientCa != null) {
            sslBuilder.clientAuth(ClientAuth.REQUIRE).trustManager(clientCa);
        } else {
            sslBuilder.clientAuth(ClientAuth.NONE);
        }
        SslContext sslContext = sslBuilder.build();

        NettyServerBuilder builder = NettyServerBuilder.forPort(port)
                .sslContext(sslContext)
                .maxInboundMessageSize(4 * 1024 * 1024);
        for (BindableService service : services) {
            builder.addService(ServerInterceptors.intercept(service, new ServerTimingInterceptor()));
        }
        this.server = builder.build();
        log.info("TLS gRPC 服务端已构造: port={}, mTLS={}", port, clientCa != null);
    }

    public void start() throws IOException {
        server.start();
        log.info("TLS gRPC 服务端已启动: port={}", server.getPort());
    }

    public int getPort() {
        return server.getPort();
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
