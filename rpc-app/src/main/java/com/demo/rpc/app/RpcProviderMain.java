package com.demo.rpc.app;

import com.demo.rpc.app.api.UserService;
import com.demo.rpc.app.service.UserServiceImpl;
import com.demo.rpc.core.registry.InMemoryServiceRegistry;
import com.demo.rpc.core.server.RpcServer;

/** RPC 服务端启动入口：java -cp ... com.demo.rpc.app.RpcProviderMain [port] */
public class RpcProviderMain {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 18080;
        InMemoryServiceRegistry registry = new InMemoryServiceRegistry();
        RpcServer server = new RpcServer("0.0.0.0", port, registry);
        server.registerService(UserService.class, new UserServiceImpl());
        server.start();
        System.out.println("PROVIDER_READY port=" + port);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        Thread.currentThread().join();
    }
}
