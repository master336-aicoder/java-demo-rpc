package com.demo.rpc.feign.api;

/** Feign 演示用的共享 DTO（record，由 Jackson 2.15+ 原生支持）。 */
public record UserDto(long id, String name, int age) {
}
