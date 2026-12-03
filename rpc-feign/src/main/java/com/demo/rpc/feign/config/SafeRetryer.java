package com.demo.rpc.feign.config;

import feign.RetryableException;
import feign.Retryer;

/**
 * 只对 GET 重试的安全重试器。
 *
 * <p>Feign 默认的 Retryer.Default 会对所有方法重试，POST 重试可能造成重复写，
 * 生产必须按方法幂等性区分——这与手写 RPC 的 @Idempotent 是同一个道理。</p>
 */
public class SafeRetryer implements Retryer {

    private final Retryer delegate = new Retryer.Default(50, 200, 2);

    @Override
    public void continueOrPropagate(RetryableException e) {
        if (!"GET".equalsIgnoreCase(e.request().httpMethod().name())) {
            throw e; // 非幂等方法不重试
        }
        delegate.continueOrPropagate(e);
    }

    @Override
    public Retryer clone() {
        return new SafeRetryer();
    }
}
