package com.demo.rpc.feign;

import com.demo.rpc.feign.api.UserDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Feign 的服务端：标准 Spring Boot REST 应用，模拟用户服务。 */
@SpringBootApplication
@RestController
public class FeignProviderApp {

    private static final Logger log = LoggerFactory.getLogger(FeignProviderApp.class);
    private static final Map<Long, UserDto> USERS = new ConcurrentHashMap<>();

    static {
        USERS.put(1L, new UserDto(1L, "张三", 28));
        USERS.put(2L, new UserDto(2L, "李四", 35));
    }

    public static void main(String[] args) {
        SpringApplication.run(FeignProviderApp.class, args);
        log.info("FEIGN_PROVIDER_READY");
    }

    @GetMapping("/users/{id}")
    public UserDto getUser(@PathVariable("id") long id,
                           @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        log.info("PROVIDER 收到 GET /users/{} traceId={}", id, traceId);
        UserDto user = USERS.get(id);
        if (user == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "user not found: " + id);
        }
        return user;
    }

    @GetMapping("/users")
    public List<UserDto> listUsers(@RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        log.info("PROVIDER 收到 GET /users traceId={}", traceId);
        return new ArrayList<>(USERS.values());
    }

    @PostMapping("/users")
    public UserDto createUser(@RequestBody UserDto user,
                              @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        log.info("PROVIDER 收到 POST /users traceId={} body={}", traceId, user);
        long id = USERS.isEmpty() ? 1L : java.util.Collections.max(USERS.keySet()) + 1;
        UserDto created = new UserDto(id, user.name(), user.age());
        USERS.put(id, created);
        return created;
    }

    @GetMapping("/boom")
    public String boom() {
        log.info("PROVIDER 收到 GET /boom（模拟服务端异常）");
        throw new IllegalStateException("模拟服务端异常");
    }
}
