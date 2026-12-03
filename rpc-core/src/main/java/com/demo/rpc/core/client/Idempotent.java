package com.demo.rpc.core.client;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标注方法可安全重试。RPC 客户端只对带此注解的方法启用超时重试。
 * 写操作/扣款类接口禁止标注，除非传入了幂等键并由服务端去重。
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface Idempotent {
}
