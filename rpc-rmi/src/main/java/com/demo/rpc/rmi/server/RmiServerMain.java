package com.demo.rpc.rmi.server;

import com.demo.rpc.rmi.api.UserServiceRemote;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;

/**
 * RMI 服务端独立进程入口：创建 Registry，把远程对象绑定到名字上。
 *
 * 用法: java -cp ... com.demo.rpc.rmi.server.RmiServerMain [registryPort，默认 11999]
 */
public class RmiServerMain {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 11999;

        // Registry 相当于 RMI 的"电话簿"：客户端通过名字查到 Stub
        Registry registry = LocateRegistry.createRegistry(port);
        UserServiceRemote service = new UserServiceImpl();
        registry.rebind("UserService", service);

        System.out.println("RMI_SERVER_READY port=" + port + " bound=UserService");

        // 保持进程存活（Registry 的线程是非守护线程，本身就能撑住 JVM）
        Thread.currentThread().join();
    }
}
