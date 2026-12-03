package com.demo.rpc.core.registry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 内存注册中心：按 serviceName 维护实例列表，带过期剔除（TTL）。
 *
 * <p>注意：这是演示/单进程测试实现，不具备跨进程一致性和高可用。
 * 生产环境必须换成 Nacos/ZK/Etcd，并增加推拉结合的变更通知与自我保护机制。</p>
 */
public class InMemoryServiceRegistry implements ServiceRegistry {

    private static final Logger log = LoggerFactory.getLogger(InMemoryServiceRegistry.class);

    private final Map<String, List<Lease>> services = new ConcurrentHashMap<>();
    private final long ttlMillis;

    public InMemoryServiceRegistry() {
        this(60_000L);
    }

    public InMemoryServiceRegistry(long ttlMillis) {
        this.ttlMillis = ttlMillis;
    }

    @Override
    public void register(ServiceMeta meta) {
        List<Lease> list = services.computeIfAbsent(meta.getServiceName(), k -> new CopyOnWriteArrayList<>());
        for (Lease lease : list) {
            if (lease.meta.address().equals(meta.address())) {
                lease.meta.setDisabled(meta.isDisabled());
                lease.renew();
                return;
            }
        }
        list.add(new Lease(meta));
        log.info("服务注册: {} -> {}", meta.getServiceName(), meta.address());
    }

    @Override
    public void unregister(ServiceMeta meta) {
        List<Lease> list = services.get(meta.getServiceName());
        if (list == null) {
            return;
        }
        list.removeIf(lease -> lease.meta.address().equals(meta.address()));
        log.info("服务注销: {} -> {}", meta.getServiceName(), meta.address());
    }

    @Override
    public boolean renew(String serviceName, String host, int port) {
        List<Lease> list = services.get(serviceName);
        if (list == null) {
            return false;
        }
        String address = host + ":" + port;
        for (Lease lease : list) {
            if (lease.meta.address().equals(address)) {
                lease.renew();
                return true;
            }
        }
        return false;
    }

    @Override
    public List<ServiceMeta> discover(String serviceName) {
        List<Lease> list = services.get(serviceName);
        if (list == null) {
            return Collections.emptyList();
        }
        long now = System.currentTimeMillis();
        List<ServiceMeta> alive = new ArrayList<>();
        for (Lease lease : list) {
            if (!lease.meta.isDisabled() && now - lease.lastRenew < ttlMillis) {
                alive.add(lease.meta);
            }
        }
        return alive;
    }

    @Override
    public List<ServiceMeta> snapshot() {
        List<ServiceMeta> all = new ArrayList<>();
        services.values().forEach(list -> list.forEach(lease -> all.add(lease.meta)));
        return all;
    }

    private static final class Lease {
        private final ServiceMeta meta;
        private volatile long lastRenew;

        private Lease(ServiceMeta meta) {
            this.meta = meta;
            renew();
        }

        private void renew() {
            this.lastRenew = System.currentTimeMillis();
        }
    }
}
