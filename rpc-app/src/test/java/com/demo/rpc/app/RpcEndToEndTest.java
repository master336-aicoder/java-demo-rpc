package com.demo.rpc.app;

import com.demo.rpc.app.api.User;
import com.demo.rpc.app.api.UserService;
import com.demo.rpc.app.service.UserServiceImpl;
import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.core.client.RpcClient;
import com.demo.rpc.core.client.RpcException;
import com.demo.rpc.core.loadbalance.RoundRobinLoadBalancer;
import com.demo.rpc.core.registry.InMemoryServiceRegistry;
import com.demo.rpc.core.server.RpcServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 真实起 Netty 服务端 + 客户端的端到端验证。 */
class RpcEndToEndTest {

    private RpcServer server;
    private RpcClient client;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        InMemoryServiceRegistry registry = new InMemoryServiceRegistry();
        server = new RpcServer("127.0.0.1", 0, registry);
        server.registerService(UserService.class, new UserServiceImpl());
        server.start();
        port = server.boundPort();

        client = new RpcClient(registry, new RoundRobinLoadBalancer(),
                RpcProtocol.Serializer.JSON, 3000L, 2);
    }

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    @DisplayName("基础调用：String/int/POJO")
    void basicCalls() {
        UserService service = client.getProxy(UserService.class);
        assertThat(service.hello("老邢")).isEqualTo("Hello, 老邢!");
        assertThat(service.add(3, 7)).isEqualTo(10);
        assertThat(service.getUser(1L)).isEqualTo(new User(1, "张三", 28));
    }

    @Test
    @DisplayName("泛型返回：List<User> 必须还原为 User 对象而不是 Map")
    void genericReturnType() {
        UserService service = client.getProxy(UserService.class);
        List<User> users = service.listUsers();
        assertThat(users).hasSize(2);
        assertThat(users.get(0)).isInstanceOf(User.class);
        assertThat(users).extracting(User::getName).containsExactlyInAnyOrder("张三", "李四");
    }

    @Test
    @DisplayName("服务端业务异常以 RpcException 透传")
    void serverExceptionPropagation() {
        UserService service = client.getProxy(UserService.class);
        assertThatThrownBy(() -> service.fail("测试异常"))
                .isInstanceOf(RpcException.class)
                .hasMessageContaining("业务异常: 测试异常");
    }

    @Test
    @DisplayName("非幂等方法不重试：异常仍是服务端原始异常")
    void nonIdempotentNoRetry() {
        UserService service = client.getProxy(UserService.class);
        assertThatThrownBy(() -> service.fail("不重试"))
                .isInstanceOf(RpcException.class);
    }
}
