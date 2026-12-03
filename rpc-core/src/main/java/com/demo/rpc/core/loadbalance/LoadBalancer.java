package com.demo.rpc.core.loadbalance;

import com.demo.rpc.core.registry.ServiceMeta;

import java.util.List;

/**
 * 客户端负载均衡：从可用实例中挑一个。
 *
 * @param key 路由键（如 userId/订单号）。一致性哈希依赖它保证同一 key 落到同一实例；
 *            轮询/随机实现可以忽略。
 */
public interface LoadBalancer {

    ServiceMeta select(String serviceName, List<ServiceMeta> instances, Object key);

    default ServiceMeta select(String serviceName, List<ServiceMeta> instances) {
        return select(serviceName, instances, null);
    }
}
