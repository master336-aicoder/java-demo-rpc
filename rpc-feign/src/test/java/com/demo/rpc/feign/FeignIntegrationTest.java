package com.demo.rpc.feign;

import com.demo.rpc.feign.api.UserClient;
import com.demo.rpc.feign.api.UserDto;
import com.demo.rpc.feign.config.FeignErrorDecoder;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

/** 真实 HTTP 集成测试：Provider 监听随机端口，Consumer 通过 Feign 代理调用。 */
class FeignIntegrationTest {

    @Test
    void feignClientShouldCallRealHttpProvider() {
        ConfigurableApplicationContext provider = new SpringApplicationBuilder(FeignProviderApp.class)
                .properties("server.port=0")
                .run();
        int port = ((WebServerApplicationContext) provider).getWebServer().getPort();

        ConfigurableApplicationContext consumer = new SpringApplicationBuilder(FeignConsumerApp.class)
                .web(WebApplicationType.NONE)
                .properties("user.service.url=http://127.0.0.1:" + port,
                        "spring.cloud.openfeign.client.config.default.read-timeout=3000")
                .run();

        try {
            UserClient client = consumer.getBean(UserClient.class);

            Assertions.assertThat(client.getUser(1L).name()).isEqualTo("张三");
            Assertions.assertThat(client.listUsers()).hasSize(2);

            UserDto created = client.createUser(new UserDto(0L, "赵六", 50));
            Assertions.assertThat(created.name()).isEqualTo("赵六");
            Assertions.assertThat(created.id()).isEqualTo(3L);

            Assertions.assertThatThrownBy(() -> client.getUser(999L))
                    .isInstanceOf(FeignErrorDecoder.ResourceNotFoundException.class);

            Assertions.assertThatThrownBy(client::boom)
                    .isInstanceOf(FeignErrorDecoder.RemoteServiceException.class)
                    .hasMessageContaining("status=500");
        } finally {
            consumer.close();
            provider.close();
        }
    }
}
