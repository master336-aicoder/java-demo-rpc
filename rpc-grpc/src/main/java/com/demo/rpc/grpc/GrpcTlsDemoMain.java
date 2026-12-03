package com.demo.rpc.grpc;

import com.demo.rpc.grpc.generated.Feature;
import com.demo.rpc.grpc.generated.Point;
import com.demo.rpc.grpc.server.RouteGuideServiceImpl;
import com.demo.rpc.grpc.tls.GrpcTlsClient;
import com.demo.rpc.grpc.tls.GrpcTlsServer;
import io.grpc.StatusRuntimeException;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * gRPC TLS / mTLS 完整演示：
 *   1) 单向 TLS：客户端验证服务端
 *   2) mTLS：服务端同时验证客户端证书
 *   3) 反向验证：mTLS 服务端拒绝无客户端证书的调用
 *   4) 反向验证：客户端不信任签发服务端证书的 CA 时握手失败
 *
 * 用法: java -cp ... com.demo.rpc.grpc.GrpcTlsDemoMain [证书目录，默认 /tmp/grpc-tls]
 */
public class GrpcTlsDemoMain {

    private static final Point TARGET = Point.newBuilder()
            .setLatitude(409146138).setLongitude(-746188906).build();

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args.length > 0 ? args[0] : "/tmp/grpc-tls");
        File ca = dir.resolve("ca.crt").toFile();
        File serverCert = dir.resolve("server.crt").toFile();
        File serverKey = dir.resolve("server.key").toFile();
        File clientCert = dir.resolve("client.crt").toFile();
        File clientKey = dir.resolve("client.key").toFile();

        // ---------- 场景 1：单向 TLS ----------
        System.out.println("=== 1) 单向 TLS（客户端验证服务端）===");
        try (GrpcTlsServer server = new GrpcTlsServer(19190, serverCert, serverKey, null,
                new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()));
             GrpcTlsClient client = new GrpcTlsClient("localhost", 19190, ca, null, null)) {
            server.start();
            Feature f = client.blockingStub().withDeadlineAfter(3, TimeUnit.SECONDS).getFeature(TARGET);
            System.out.println("TLS 调用成功 -> " + f.getName());
            if (!"Patriot's Grove".equals(f.getName())) {
                throw new AssertionError("TLS 响应内容不符: " + f.getName());
            }
        }

        // ---------- 场景 2：双向 mTLS ----------
        System.out.println("\n=== 2) mTLS（双向证书校验）===");
        try (GrpcTlsServer server = new GrpcTlsServer(19191, serverCert, serverKey, ca,
                new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()));
             GrpcTlsClient client = new GrpcTlsClient("localhost", 19191, ca, clientCert, clientKey)) {
            server.start();
            Feature f = client.blockingStub().withDeadlineAfter(3, TimeUnit.SECONDS).getFeature(TARGET);
            System.out.println("mTLS 调用成功 -> " + f.getName());
            if (!"Patriot's Grove".equals(f.getName())) {
                throw new AssertionError("mTLS 响应内容不符: " + f.getName());
            }
        }

        // ---------- 场景 3：mTLS 服务端拒绝无证书客户端 ----------
        System.out.println("\n=== 3) 反向验证：mTLS 服务端拒绝无客户端证书 ===");
        try (GrpcTlsServer server = new GrpcTlsServer(19192, serverCert, serverKey, ca,
                new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()));
             GrpcTlsClient client = new GrpcTlsClient("localhost", 19192, ca, null, null)) {
            server.start();
            try {
                client.blockingStub().withDeadlineAfter(3, TimeUnit.SECONDS).getFeature(TARGET);
                throw new AssertionError("无客户端证书竟然调用成功，说明 mTLS 未生效");
            } catch (StatusRuntimeException e) {
                System.out.println("按预期被拒绝: status=" + e.getStatus().getCode());
            }
        }

        // ---------- 场景 4：客户端信任错误的 CA ----------
        System.out.println("\n=== 4) 反向验证：客户端不信任服务端 CA ===");
        try (GrpcTlsServer server = new GrpcTlsServer(19193, serverCert, serverKey, null,
                new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()));
             // 故意把客户端证书当作 CA 传进去，它无法验证服务端证书签名
             GrpcTlsClient client = new GrpcTlsClient("localhost", 19193, clientCert, null, null)) {
            server.start();
            try {
                client.blockingStub().withDeadlineAfter(3, TimeUnit.SECONDS).getFeature(TARGET);
                throw new AssertionError("信任错误 CA 竟然调用成功，说明 TLS 校验未生效");
            } catch (StatusRuntimeException e) {
                System.out.println("按预期被拒绝: status=" + e.getStatus().getCode());
            }
        }

        System.out.println("\nGRPC_TLS_DEMO_DONE");
    }
}
