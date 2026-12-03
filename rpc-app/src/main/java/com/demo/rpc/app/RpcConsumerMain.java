package com.demo.rpc.app;

import com.demo.rpc.app.api.User;
import com.demo.rpc.app.api.UserService;
import com.demo.rpc.core.client.RpcClient;
import com.demo.rpc.core.registry.ServiceMeta;
import com.demo.rpc.core.registry.ServiceDiscovery;

import java.util.List;

/** RPC 客户端启动入口：java -cp ... com.demo.rpc.app.RpcConsumerMain [host:port] */
public class RpcConsumerMain {

    public static void main(String[] args) {
        String address = args.length > 0 ? args[0] : "127.0.0.1:18080";
        String[] parts = address.split(":");
        ServiceDiscovery discovery = serviceName -> List.of(
                new ServiceMeta(serviceName, parts[0], Integer.parseInt(parts[1])));

        try (RpcClient client = new RpcClient(discovery)) {
            UserService service = client.getProxy(UserService.class);
            System.out.println("hello    = " + service.hello("gRPC & Netty"));
            System.out.println("add      = " + service.add(123, 456));
            User user = service.getUser(2L);
            System.out.println("getUser  = " + user);
            List<User> users = service.listUsers();
            System.out.println("listUsers= " + users.size() + " -> " + users);
            System.out.println("CONSUMER_DONE");
        }
    }
}
