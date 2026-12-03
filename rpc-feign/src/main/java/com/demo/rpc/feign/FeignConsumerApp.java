package com.demo.rpc.feign;

import com.demo.rpc.feign.api.UserClient;
import com.demo.rpc.feign.api.UserDto;
import com.demo.rpc.feign.config.FeignErrorDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.ConfigurableApplicationContext;

/** Feign 消费者独立运行入口：java -cp ... com.demo.rpc.feign.FeignConsumerApp */
@SpringBootApplication
@EnableFeignClients(clients = UserClient.class)
public class FeignConsumerApp {

    private static final Logger log = LoggerFactory.getLogger(FeignConsumerApp.class);

    public static void main(String[] args) {
        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(FeignConsumerApp.class)
                .web(WebApplicationType.NONE)   // 消费者不监听端口
                .run(args);

        try {
            UserClient client = ctx.getBean(UserClient.class);

            System.out.println("=== 1) GET 单个用户 ===");
            UserDto user = client.getUser(1L);
            System.out.println("getUser(1) = " + user);
            if (!"张三".equals(user.name())) {
                throw new AssertionError("getUser 返回不符: " + user);
            }

            System.out.println("=== 2) GET 用户列表 ===");
            var users = client.listUsers();
            System.out.println("listUsers = " + users);
            if (users.size() < 2) {
                throw new AssertionError("listUsers 数量不足: " + users.size());
            }

            System.out.println("=== 3) POST 创建用户 ===");
            UserDto created = client.createUser(new UserDto(0L, "王五", 40));
            System.out.println("createUser = " + created);
            if (!"王五".equals(created.name())) {
                throw new AssertionError("createUser 返回不符: " + created);
            }

            System.out.println("=== 4) ErrorDecoder 处理 500 ===");
            try {
                client.boom();
                throw new AssertionError("应该抛出 RemoteServiceException");
            } catch (FeignErrorDecoder.RemoteServiceException e) {
                System.out.println("捕获预期异常: " + e.getClass().getSimpleName() + " -> " + e.getMessage());
            }

            System.out.println("FEIGN_CONSUMER_DONE");
        } finally {
            ctx.close();
        }
    }
}
