package com.demo.rpc.rmi;

import com.demo.rpc.rmi.api.User;
import com.demo.rpc.rmi.api.UserCallback;
import com.demo.rpc.rmi.api.UserServiceRemote;
import com.demo.rpc.rmi.server.UserServiceImpl;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** 真实 RMI 集成测试：Registry + 导出远程对象 + Stub 调用 + 异常传播 + 分布式回调。 */
class RmiIntegrationTest {

    @Test
    void rmiShouldSupportCallsExceptionsAndCallback() throws Exception {
        int port = freePort();
        Registry registry = LocateRegistry.createRegistry(port);
        UserServiceImpl service = new UserServiceImpl();
        registry.rebind("UserService", service);

        AtomicReference<User> callbackResult = new AtomicReference<>();
        CapturingCallback callback = new CapturingCallback(callbackResult);

        try {
            UserServiceRemote stub = (UserServiceRemote) registry.lookup("UserService");

            // 1) 基本调用 + Serializable DTO
            Assertions.assertThat(stub.hello("test")).contains("RMI");
            Assertions.assertThat(stub.getUser(1L).name()).isEqualTo("张三");
            Assertions.assertThat(stub.listUsers()).hasSize(2);

            // 2) 异常跨网络传播
            Assertions.assertThatThrownBy(() -> stub.getUser(999L))
                    .isInstanceOf(RemoteException.class)
                    .hasMessageContaining("not found");
            Assertions.assertThatThrownBy(stub::fail)
                    .isInstanceOf(RemoteException.class)
                    .hasMessageContaining("模拟异常");

            // 3) 分布式回调：服务端反向调用客户端导出的对象
            stub.registerCallback(callback);
            User created = stub.createUser(new User(0L, "赵六", 50));
            Assertions.assertThat(created.name()).isEqualTo("赵六");

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (callbackResult.get() == null && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(20);
            }
            Assertions.assertThat(callbackResult.get())
                    .as("服务端回调应在 3 秒内到达客户端")
                    .isNotNull()
                    .extracting(User::name)
                    .isEqualTo("赵六");
        } finally {
            UnicastRemoteObject.unexportObject(callback, true);
            registry.unbind("UserService");
            UnicastRemoteObject.unexportObject(service, true);
            UnicastRemoteObject.unexportObject(registry, true);
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    /** 客户端导出的回调对象，用 AtomicReference 捕获服务端反向调用传来的 User。 */
    static class CapturingCallback extends UnicastRemoteObject implements UserCallback {
        private static final long serialVersionUID = 1L;
        private final AtomicReference<User> result;

        CapturingCallback(AtomicReference<User> result) throws RemoteException {
            super();
            this.result = result;
        }

        @Override
        public void onUserCreated(User user) {
            result.set(user);
        }
    }
}
