package com.demo.rpc.grpc;

import com.demo.rpc.grpc.client.RouteGuideClient;
import com.demo.rpc.grpc.generated.Feature;
import com.demo.rpc.grpc.generated.Point;
import com.demo.rpc.grpc.generated.RouteNote;
import com.demo.rpc.grpc.generated.RouteSummary;
import com.demo.rpc.grpc.server.GrpcServer;
import com.demo.rpc.grpc.server.RouteGuideServiceImpl;

import java.util.List;

/** gRPC 四种通信模式独立运行入口：java -cp ... com.demo.rpc.grpc.GrpcDemoMain [port] */
public class GrpcDemoMain {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 19090;
        try (GrpcServer server = new GrpcServer(port,
                new RouteGuideServiceImpl(RouteGuideServiceImpl.defaultFeatures()))) {
            server.start();
            System.out.println("GRPC_SERVER_READY port=" + port);

            try (RouteGuideClient client = new RouteGuideClient("127.0.0.1", server.getPort())) {
                System.out.println("\n--- 1) Unary RPC ---");
                Feature f = client.getFeature(409146138, -746188906);
                System.out.println("GetFeature -> " + f.getName());

                System.out.println("\n--- 2) Server Streaming ---");
                List<Feature> features = client.listFeatures(0, -1_800_000_000,
                        500_000_000, 1_800_000_000);
                System.out.println("ListFeatures -> " + features.size() + " 条: "
                        + features.stream().map(Feature::getName).toList());

                System.out.println("\n--- 3) Client Streaming ---");
                List<Point> points = List.of(
                        Point.newBuilder().setLatitude(409146138).setLongitude(-746188906).build(),
                        Point.newBuilder().setLatitude(404701380).setLongitude(-734188156).build(),
                        Point.newBuilder().setLatitude(1).setLongitude(1).build());
                RouteSummary summary = client.recordRoute(points);
                System.out.println("RecordRoute -> points=" + summary.getPointCount()
                        + ", features=" + summary.getFeatureCount());

                System.out.println("\n--- 4) Bidirectional Streaming ---");
                Point loc = Point.newBuilder().setLatitude(1).setLongitude(2).build();
                List<RouteNote> notes = List.of(
                        RouteNote.newBuilder().setMessage("note-A").setLocation(loc).build(),
                        RouteNote.newBuilder().setMessage("note-B").setLocation(loc).build());
                List<RouteNote> received = client.routeChat(notes);
                System.out.println("RouteChat -> 收到 " + received.size() + " 条: "
                        + received.stream().map(RouteNote::getMessage).toList());

                System.out.println("\n--- 5) Deadline ---");
                System.out.println("Deadline 生效 = " + client.deadlineWorks());
            }
            System.out.println("\nGRPC_DEMO_DONE");
        }
    }
}
