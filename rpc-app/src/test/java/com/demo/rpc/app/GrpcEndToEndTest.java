package com.demo.rpc.app;

import com.demo.rpc.grpc.client.RouteGuideClient;
import com.demo.rpc.grpc.generated.Feature;
import com.demo.rpc.grpc.generated.Point;
import com.demo.rpc.grpc.generated.RouteNote;
import com.demo.rpc.grpc.generated.RouteSummary;
import com.demo.rpc.grpc.server.GrpcServer;
import com.demo.rpc.grpc.server.RouteGuideServiceImpl;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 真实 gRPC 服务：四种通信模式 + 错误传播 + Deadline。 */
class GrpcEndToEndTest {

    private GrpcServer server;
    private RouteGuideClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = new GrpcServer(0, new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()));
        server.start();
        client = new RouteGuideClient("127.0.0.1", server.getPort());
    }

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    @DisplayName("一元 RPC + INVALID_ARGUMENT 错误传播")
    void unary() {
        Feature feature = client.getFeature(409146138, -746188906);
        assertThat(feature.getName()).isEqualTo("Patriot's Grove");

        assertThatThrownBy(() -> client.getFeature(999_999_999, 999_999_999))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    @DisplayName("服务端流式：一次请求多条响应")
    void serverStreaming() {
        List<Feature> features = client.listFeatures(0, -1_800_000_000,
                500_000_000, 1_800_000_000);
        assertThat(features).hasSizeGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("客户端流式：多条请求一条汇总")
    void clientStreaming() throws Exception {
        List<Point> points = List.of(
                Point.newBuilder().setLatitude(409146138).setLongitude(-746188906).build(),
                Point.newBuilder().setLatitude(404701380).setLongitude(-734188156).build(),
                Point.newBuilder().setLatitude(1).setLongitude(1).build());
        RouteSummary summary = client.recordRoute(points);
        assertThat(summary.getPointCount()).isEqualTo(3);
        assertThat(summary.getFeatureCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("双向流式：边发边收")
    void bidirectionalStreaming() throws Exception {
        Point location = Point.newBuilder().setLatitude(1).setLongitude(2).build();
        List<RouteNote> notes = List.of(
                RouteNote.newBuilder().setMessage("first").setLocation(location).build(),
                RouteNote.newBuilder().setMessage("second").setLocation(location).build());
        List<RouteNote> received = client.routeChat(notes);
        // 服务端对每条 note 回放历史：第1条->[first]，第2条->[first,second]
        assertThat(received).extracting(RouteNote::getMessage)
                .contains("first", "second");
    }

    @Test
    @DisplayName("Deadline 超时返回 DEADLINE_EXCEEDED")
    void deadline() {
        assertThat(client.deadlineWorks()).isTrue();
    }
}
