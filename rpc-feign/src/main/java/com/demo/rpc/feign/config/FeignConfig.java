package com.demo.rpc.feign.config;

import feign.RequestInterceptor;
import feign.Retryer;
import feign.codec.ErrorDecoder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Feign 客户端的局部配置（只作用于 UserClient，不污染其他 Feign 客户端）。 */
@Configuration
public class FeignConfig {

    @Bean
    public RequestInterceptor traceRequestInterceptor() {
        return new TraceRequestInterceptor();
    }

    @Bean
    public Retryer safeRetryer() {
        return new SafeRetryer();
    }

    @Bean
    public ErrorDecoder feignErrorDecoder() {
        return new FeignErrorDecoder();
    }
}
