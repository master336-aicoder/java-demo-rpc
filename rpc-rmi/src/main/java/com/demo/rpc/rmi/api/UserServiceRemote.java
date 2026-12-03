package com.demo.rpc.rmi.api;

import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.List;

/**
 * RMI 远程接口：必须 extends java.rmi.Remote，且每个方法都要声明 throws RemoteException。
 *
 * <p>这个接口就是客户端与服务端的契约，双方必须把它放在同一个包、同一个类路径下——
 * 这是 RMI "Java-to-Java" 局限的根源：没有像 .proto 那样的语言中立 schema。</p>
 */
public interface UserServiceRemote extends Remote {

    String hello(String name) throws RemoteException;

    User getUser(long id) throws RemoteException;

    List<User> listUsers() throws RemoteException;

    User createUser(User user) throws RemoteException;

    /** 测试异常传播：服务端抛出的业务异常如何跨越网络到达客户端。 */
    void fail() throws RemoteException;

    /** 注册回调对象，用于演示 RMI 的反向调用能力。 */
    void registerCallback(UserCallback callback) throws RemoteException;
}
