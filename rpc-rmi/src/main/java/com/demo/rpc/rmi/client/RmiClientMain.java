package com.demo.rpc.rmi.client;

import com.demo.rpc.rmi.api.User;
import com.demo.rpc.rmi.api.UserCallback;
import com.demo.rpc.rmi.api.UserServiceRemote;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.List;

/**
 * RMI 客户端独立进程入口：从 Registry 查名拿到 Stub，像调本地方法一样调用远程对象。
 *
 * 用法: java -cp ... com.demo.rpc.rmi.client.RmiClientMain [registryPort，默认 11999]
 */
public class RmiClientMain {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 11999;

        Registry registry = LocateRegistry.getRegistry("127.0.0.1", port);
        UserServiceRemote service = (UserServiceRemote) registry.lookup("UserService");

        System.out.println("=== 1) 基本调用 ===");
        System.out.println("hello = " + service.hello("RMI"));
        User user = service.getUser(1L);
        System.out.println("getUser(1) = " + user);
        if (!"张三".equals(user.name())) {
            throw new AssertionError("getUser 返回不符: " + user);
        }

        System.out.println("=== 2) 泛型返回（Serializable 对象列表）===");
        List<User> users = service.listUsers();
        System.out.println("listUsers = " + users);
        if (users.size() < 2) {
            throw new AssertionError("listUsers 数量不足: " + users.size());
        }

        System.out.println("=== 3) 异常传播 ===");
        try {
            service.fail();
            throw new AssertionError("应该抛出 RemoteException");
        } catch (RemoteException e) {
            System.out.println("捕获预期异常: " + e.getClass().getSimpleName() + " -> " + e.getMessage());
        }

        System.out.println("=== 4) 分布式回调（服务端反向调用客户端）===");
        UserCallback callback = new UserCallbackImpl();
        service.registerCallback(callback);
        User created = service.createUser(new User(0L, "王五", 40));
        System.out.println("createUser = " + created);
        Thread.sleep(500); // 等待回调异步到达
        UnicastRemoteObject.unexportObject(callback, true); // 释放回调对象端口

        System.out.println("RMI_CLIENT_DONE");
    }
}
