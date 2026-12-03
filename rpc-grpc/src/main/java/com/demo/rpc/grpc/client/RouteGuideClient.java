package com.demo.rpc.grpc.client;

import com.demo.rpc.grpc.generated.Feature;
import com.demo.rpc.grpc.generated.Point;
import com.demo.rpc.grpc.generated.Rectangle;
import com.demo.rpc.grpc.generated.RouteGuideGrpc;
import com.demo.rpc.grpc.generated.RouteNote;
import com.demo.rpc.grpc.generated.RouteSummary;
import com.demo.rpc.grpc.interceptor.ClientMetadataInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 客户端：四种通信模式的完整调用示例，含 Deadline 与错误处理。
 */
public class RouteGuideClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RouteGuideClient.class);

    private final ManagedChannel channel;
    private final RouteGuideGrpc.RouteGuideBlockingStub blockingStub;
    private final RouteGuideGrpc.RouteGuideStub asyncStub;

    public RouteGuideClient(String host, int port) {
        channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .intercept(new ClientMetadataInterceptor("route-guide-demo"))
                .maxInboundMessageSize(4 * 1024 * 1024)
                .build();
        blockingStub = RouteGuideGrpc.newBlockingStub(channel);
        asyncStub = RouteGuideGrpc.newStub(channel);
    }

    /** 1. Unary + 错误传播 */
    public Feature getFeature(int lat, int lon) {
        Point point = Point.newBuilder().setLatitude(lat).setLongitude(lon).build();
        try {
            Feature feature = blockingStub
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getFeature(point);
            log.info("Unary 结果: {}", feature.getName());
            return feature;
        } catch (StatusRuntimeException e) {
            log.warn("Unary 失败: status={}, desc={}", e.getStatus().getCode(), e.getStatus().getDescription());
            throw e;
        }
    }

    /** 演示 Deadline：服务端若超时会返回 DEADLINE_EXCEEDED。 */
    public boolean deadlineWorks() {
        try {
            blockingStub.withDeadlineAfter(1, TimeUnit.MILLISECONDS)
                    .getFeature(Point.newBuilder().setLatitude(1).setLongitude(1).build());
            return false;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED;
        }
    }

    /** 2. Server streaming：阻塞 stub 用 Iterator 消费。 */
    public List<Feature> listFeatures(int loLat, int loLon, int hiLat, int hiLon) {
        Rectangle rect = Rectangle.newBuilder()
                .setLo(Point.newBuilder().setLatitude(loLat).setLongitude(loLon))
                .setHi(Point.newBuilder().setLatitude(hiLat).setLongitude(hiLon))
                .build();
        Iterator<Feature> it = blockingStub.withDeadlineAfter(3, TimeUnit.SECONDS).listFeatures(rect);
        List<Feature> result = new ArrayList<>();
        it.forEachRemaining(result::add);
        log.info("Server streaming 收到 {} 条", result.size());
        return result;
    }

    /** 3. Client streaming：用异步 stub 拿到 requestObserver。 */
    public RouteSummary recordRoute(List<Point> points) throws InterruptedException,
            java.util.concurrent.ExecutionException, java.util.concurrent.TimeoutException {
        CompletableFuture<RouteSummary> future = new CompletableFuture<>();
        StreamObserver<Point> requestObserver = asyncStub.recordRoute(new StreamObserver<>() {
            @Override
            public void onNext(RouteSummary summary) {
                future.complete(summary);
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                log.info("Client streaming 完成");
            }
        });
        points.forEach(requestObserver::onNext);
        requestObserver.onCompleted();
        RouteSummary summary = future.get(5, TimeUnit.SECONDS);
        log.info("Client streaming 汇总: points={}, features={}",
                summary.getPointCount(), summary.getFeatureCount());
        return summary;
    }

    /** 4. Bidirectional streaming：边发边收，用 CountDownLatch 等待全部回包。 */
    public List<RouteNote> routeChat(List<RouteNote> notes) throws InterruptedException {
        List<RouteNote> received = java.util.Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(1);
        StreamObserver<RouteNote> requestObserver = asyncStub.routeChat(new StreamObserver<>() {
            @Override
            public void onNext(RouteNote note) {
                received.add(note);
                log.info("Bidi 收到: {}", note.getMessage());
            }

            @Override
            public void onError(Throwable t) {
                log.error("Bidi 流异常", t);
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });
        notes.forEach(requestObserver::onNext);
        requestObserver.onCompleted();
        if (!latch.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("双向流超时");
        }
        // onCompleted 是服务端流结束信号，gRPC 保证此前所有 onNext 已交付
        return new ArrayList<>(received);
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
