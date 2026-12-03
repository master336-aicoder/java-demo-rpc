package com.demo.rpc.feign.api;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.util.List;

/**
 * 声明式 REST 客户端：接口即契约。
 *
 * <p>OpenFeign 在启动时会为这个接口生成 JDK 动态代理，
 * 把 Spring MVC 注解解析成 HTTP 请求（这就是它和手写 RPC 代理的本质区别：
 * 同样用代理，但 Feign 代理产出的是 HTTP Request，手写 RPC 产出的是自定义协议帧）。</p>
 */
@FeignClient(
        name = "user-service",
        url = "${user.service.url:http://127.0.0.1:18082}",
        configuration = com.demo.rpc.feign.config.FeignConfig.class
)
public interface UserClient {

    @GetMapping("/users/{id}")
    UserDto getUser(@PathVariable("id") long id);

    @GetMapping("/users")
    List<UserDto> listUsers();

    @PostMapping("/users")
    UserDto createUser(@RequestBody UserDto user);

    /** 服务端返回 500，用于验证 ErrorDecoder。 */
    @GetMapping("/boom")
    String boom();
}
