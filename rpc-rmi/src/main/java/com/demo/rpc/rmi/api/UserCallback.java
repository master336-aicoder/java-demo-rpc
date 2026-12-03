package com.demo.rpc.rmi.api;

import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * 回调接口：由客户端实现并导出为远程对象，服务端持有它的 Stub 反向调用客户端。
 * 这是 RMI 独有的"分布式对象"能力——gRPC 的双向流是消息层面的，不是对象引用层面的。
 */
public interface UserCallback extends Remote {

    void onUserCreated(User user) throws RemoteException;
}
