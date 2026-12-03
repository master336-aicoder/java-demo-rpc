package com.demo.rpc.rmi.api;

import java.io.Serializable;

/**
 * RMI 传输的 DTO 必须实现 Serializable —— 这是 RMI 与 gRPC/OpenFeign 最大的区别之一：
 * RMI 直接传输 Java 对象（含类结构），后两者传输的是 schema 约束的字节或 JSON。
 */
public record User(long id, String name, int age) implements Serializable {

    private static final long serialVersionUID = 1L;

    @Override
    public String toString() {
        return "User{id=" + id + ", name='" + name + "', age=" + age + '}';
    }
}
