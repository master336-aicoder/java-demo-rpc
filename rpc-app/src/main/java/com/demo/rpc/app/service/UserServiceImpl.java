package com.demo.rpc.app.service;

import com.demo.rpc.app.api.User;
import com.demo.rpc.app.api.UserService;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class UserServiceImpl implements UserService {

    private final Map<Long, User> users = new ConcurrentHashMap<>();

    public UserServiceImpl() {
        users.put(1L, new User(1, "张三", 28));
        users.put(2L, new User(2, "李四", 35));
    }

    @Override
    public String hello(String name) {
        return "Hello, " + name + "!";
    }

    @Override
    public User getUser(long id) {
        User user = users.get(id);
        if (user == null) {
            throw new IllegalArgumentException("用户不存在: " + id);
        }
        return user;
    }

    @Override
    public List<User> listUsers() {
        return List.copyOf(users.values());
    }

    @Override
    public int add(int a, int b) {
        return a + b;
    }

    @Override
    public void fail(String reason) {
        throw new IllegalStateException("业务异常: " + reason);
    }
}
