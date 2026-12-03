package com.demo.rpc.grpc.server;

import com.demo.rpc.grpc.generated.Feature;
import com.demo.rpc.grpc.generated.Point;
import com.demo.rpc.grpc.generated.Rectangle;
import com.demo.rpc.grpc.generated.RouteGuideGrpc;
import com.demo.rpc.grpc.generated.RouteNote;
import com.demo.rpc.grpc.generated.RouteSummary;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 服务端：四种通信模式的参考实现。
 *
 * <p>重点：</p>
 * <ul>
 *   <li>每个 StreamObserver 只能被一个线程写；流式方法内不要并发 onNext</li>
 *   <li>异常要转成 StatusRuntimeException，不能吞掉或只打印日志</li>
 *   <li>双向流用 requestObserver 的 onNext 做回推，backpressure 由 onReady 控制</li>
 * </ul>
 */
public class RouteGuideServiceImpl extends RouteGuideGrpc.RouteGuideImplBase {

    private static final Logger log = LoggerFactory.getLogger(RouteGuideServiceImpl.class);

    private final List<Feature> features;
    private final Map<String, List<RouteNote>> notes = new ConcurrentHashMap<>();

    public RouteGuideServiceImpl(List<Feature> features) {
        this.features = List.copyOf(features);
    }

    /** 1. Unary：非法经纬度返回 INVALID_ARGUMENT，便于演示错误传播。 */
    @Override
    public void getFeature(Point request, StreamObserver<Feature> responseObserver) {
        // 坐标为"度 * 1e7"的微度整数，合法范围 ±90° / ±180°
        if (request.getLatitude() < -900_000_000 || request.getLatitude() > 900_000_000
                || request.getLongitude() < -1_800_000_000 || request.getLongitude() > 1_800_000_000) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("经纬度超出范围: " + request)
                    .asRuntimeException());
            return;
        }
        Feature feature = features.stream()
                .filter(f -> f.getLocation().equals(request))
                .findFirst()
                .orElse(Feature.newBuilder()
                        .setName("")
                        .setLocation(request)
                        .build());
        responseObserver.onNext(feature);
        responseObserver.onCompleted();
    }

    /** 2. Server streaming：按需发出多个 onNext，最后 onCompleted。 */
    @Override
    public void listFeatures(Rectangle request, StreamObserver<Feature> responseObserver) {
        int left = Math.min(request.getLo().getLongitude(), request.getHi().getLongitude());
        int right = Math.max(request.getLo().getLongitude(), request.getHi().getLongitude());
        int bottom = Math.min(request.getLo().getLatitude(), request.getHi().getLatitude());
        int top = Math.max(request.getLo().getLatitude(), request.getHi().getLatitude());
        features.stream()
                .filter(f -> f.getLocation().getLatitude() >= bottom
                        && f.getLocation().getLatitude() <= top
                        && f.getLocation().getLongitude() >= left
                        && f.getLocation().getLongitude() <= right)
                .forEach(responseObserver::onNext);
        responseObserver.onCompleted();
    }

    /** 3. Client streaming：在 onCompleted 时汇总回一个响应。 */
    @Override
    public StreamObserver<Point> recordRoute(StreamObserver<RouteSummary> responseObserver) {
        return new StreamObserver<>() {
            private int pointCount;
            private int featureCount;
            private final long start = System.nanoTime();

            @Override
            public void onNext(Point point) {
                pointCount++;
                if (features.stream().anyMatch(f -> f.getLocation().equals(point))) {
                    featureCount++;
                }
            }

            @Override
            public void onError(Throwable t) {
                log.warn("recordRoute 客户端流中断", t);
            }

            @Override
            public void onCompleted() {
                int elapsed = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                responseObserver.onNext(RouteSummary.newBuilder()
                        .setPointCount(pointCount)
                        .setFeatureCount(featureCount)
                        .setElapsedTime(elapsed)
                        .build());
                responseObserver.onCompleted();
            }
        };
    }

    /** 4. Bidirectional streaming：每收到一条 note，把该位置的历史记录全部回推。 */
    @Override
    public StreamObserver<RouteNote> routeChat(StreamObserver<RouteNote> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(RouteNote note) {
                String key = note.getLocation().getLatitude() + "," + note.getLocation().getLongitude();
                List<RouteNote> history = notes.computeIfAbsent(key, k -> new ArrayList<>());
                synchronized (history) {
                    history.add(note);
                    // 回放包含当前 note 在内的全部历史（route_chat 的标准语义）
                    history.forEach(responseObserver::onNext);
                }
            }

            @Override
            public void onError(Throwable t) {
                log.warn("routeChat 客户端流中断", t);
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }

    public static List<Feature> defaultFeatures() {
        return List.of(
                Feature.newBuilder().setName("Patriot's Grove").setLocation(Point.newBuilder()
                        .setLatitude(409146138).setLongitude(-746188906).build()).build(),
                Feature.newBuilder().setName("Berkshire Valley Management Area").setLocation(Point.newBuilder()
                        .setLatitude(404701380).setLongitude(-734188156).build()).build(),
                Feature.newBuilder().setName("N observation point").setLocation(Point.newBuilder()
                        .setLatitude(100000000).setLongitude(200000000).build()).build()
        );
    }
}
