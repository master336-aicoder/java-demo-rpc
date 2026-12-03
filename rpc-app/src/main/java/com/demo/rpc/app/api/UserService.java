package com.demo.rpc.app.api;

import com.demo.rpc.core.client.Idempotent;

import java.util.List;

/** 业务接口：客户端与服务端共享的契约。 */
public interface UserService {

    @Idempotent
    String hello(String name);

    @Idempotent
    User getUser(long id);

    @Idempotent
    List<User> listUsers();

    int add(int a, int b);

    /** 演示服务端异常透传。 */
    void fail(String reason);
}
