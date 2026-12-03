package com.demo.rpc.rmi.client;

import com.demo.rpc.rmi.api.User;
import com.demo.rpc.rmi.api.UserCallback;

import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;

/** 客户端实现的回调对象，同样要导出为远程对象，服务端才能拿到它的 Stub 反向调用。 */
public class UserCallbackImpl extends UnicastRemoteObject implements UserCallback {

    private static final long serialVersionUID = 1L;

    public UserCallbackImpl() throws RemoteException {
        super();
        System.out.println("RMI 客户端: 回调对象已导出");
    }

    @Override
    public void onUserCreated(User user) {
        System.out.println("RMI 回调到达客户端: " + user);
    }
}
