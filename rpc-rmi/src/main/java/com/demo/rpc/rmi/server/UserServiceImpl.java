package com.demo.rpc.rmi.server;

import com.demo.rpc.rmi.api.User;
import com.demo.rpc.rmi.api.UserCallback;
import com.demo.rpc.rmi.api.UserServiceRemote;

import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 远程对象实现：继承 UnicastRemoteObject 即完成"导出"（export），
 * RMI 运行时会为它创建 Stub/Skeleton 并在一个匿名端口监听。
 */
public class UserServiceImpl extends UnicastRemoteObject implements UserServiceRemote {

    private static final long serialVersionUID = 1L;

    private final Map<Long, User> users = new ConcurrentHashMap<>();
    private final List<UserCallback> callbacks = Collections.synchronizedList(new ArrayList<>());

    public UserServiceImpl() throws RemoteException {
        super(); // 导出对象，端口由 RMI 运行时动态分配（生产防火墙不友好的根源）
        users.put(1L, new User(1L, "张三", 28));
        users.put(2L, new User(2L, "李四", 35));
    }

    @Override
    public String hello(String name) {
        return "Hello, " + name + "! (from Java RMI)";
    }

    @Override
    public User getUser(long id) throws RemoteException {
        User user = users.get(id);
        if (user == null) {
            // 业务异常通过 RemoteException 回传，客户端拿到的是异常类型 + message
            throw new RemoteException("user not found: " + id);
        }
        return user;
    }

    @Override
    public List<User> listUsers() {
        return new ArrayList<>(users.values());
    }

    @Override
    public User createUser(User user) {
        long id = users.isEmpty() ? 1L : Collections.max(users.keySet()) + 1;
        User created = new User(id, user.name(), user.age());
        users.put(id, created);

        // 分布式回调：服务端反向调用客户端导出的回调对象
        for (UserCallback callback : callbacks) {
            try {
                callback.onUserCreated(created);
            } catch (RemoteException e) {
                System.err.println("回调客户端失败: " + e.getMessage());
            }
        }
        return created;
    }

    @Override
    public void fail() throws RemoteException {
        throw new RemoteException("服务端模拟异常: RMI 异常跨网络传播");
    }

    @Override
    public void registerCallback(UserCallback callback) {
        callbacks.add(callback);
        System.out.println("RMI 服务端: 已注册客户端回调，当前回调数=" + callbacks.size());
    }
}
