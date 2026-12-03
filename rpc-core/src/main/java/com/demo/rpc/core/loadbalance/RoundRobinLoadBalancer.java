package com.demo.rpc.core.loadbalance;

import com.demo.rpc.core.registry.ServiceMeta;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** 轮询：每个 service 独立计数器，线程安全。 */
public class RoundRobinLoadBalancer implements LoadBalancer {

    private final ConcurrentHashMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @Override
    public ServiceMeta select(String serviceName, List<ServiceMeta> instances, Object key) {
        if (instances == null || instances.isEmpty()) {
            return null;
        }
        AtomicInteger counter = counters.computeIfAbsent(serviceName, k -> new AtomicInteger());
        int index = (counter.getAndIncrement() & Integer.MAX_VALUE) % instances.size();
        return instances.get(index);
    }
}
