package com.demo.rpc.grpc.server;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import com.demo.rpc.grpc.interceptor.ServerTimingInterceptor;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.grpc.services.HealthStatusManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 服务端封装：集成健康检查、反射服务（grpcurl 可探测）与优雅关闭。
 */
public class GrpcServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GrpcServer.class);

    private final Server server;
    private final HealthStatusManager health = new HealthStatusManager();

    public GrpcServer(int port, BindableService... services) {
        ServerBuilder<?> builder = ServerBuilder.forPort(port);
        for (BindableService service : services) {
            builder.addService(ServerInterceptors.intercept(service, new ServerTimingInterceptor()));
            health.setStatus(service.getClass().getSimpleName(),
                    io.grpc.health.v1.HealthCheckResponse.ServingStatus.SERVING);
        }
        server = builder
                .addService(health.getHealthService())
                .addService(ProtoReflectionService.newInstance())
                .maxInboundMessageSize(4 * 1024 * 1024)
                .build();
    }

    public void start() throws IOException {
        server.start();
        log.info("gRPC 服务启动: port={}, services={}", server.getPort(), server.getServices().size());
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
        log.info("gRPC 服务已关闭");
    }
}
