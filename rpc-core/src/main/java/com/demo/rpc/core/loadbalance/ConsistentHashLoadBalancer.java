package com.demo.rpc.core.loadbalance;

import com.demo.rpc.core.registry.ServiceMeta;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 一致性哈希（虚拟节点）：实例上下线时只影响相邻节点，适合带本地缓存/会话粘连的调用。
 * 环以实例列表签名做失效判断，避免每次请求都重建。
 */
public class ConsistentHashLoadBalancer implements LoadBalancer {

    private static final int VIRTUAL_NODES = 160;

    private final Map<String, NavigableMap<Long, ServiceMeta>> rings = new ConcurrentHashMap<>();
    private final Map<String, String> signatures = new ConcurrentHashMap<>();

    @Override
    public ServiceMeta select(String serviceName, List<ServiceMeta> instances, Object key) {
        if (instances == null || instances.isEmpty()) {
            return null;
        }
        String signature = signature(instances);
        NavigableMap<Long, ServiceMeta> ring = rings.get(serviceName);
        if (ring == null || !signature.equals(signatures.get(serviceName))) {
            ring = buildRing(instances);
            rings.put(serviceName, ring);
            signatures.put(serviceName, signature);
        }
        if (key == null) {
            // 无业务键时退化为按实例列表顺序的第一个，避免伪随机
            return instances.get(0);
        }
        long hash = hash(String.valueOf(key));
        Map.Entry<Long, ServiceMeta> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }
        return entry.getValue();
    }

    private static NavigableMap<Long, ServiceMeta> buildRing(List<ServiceMeta> instances) {
        NavigableMap<Long, ServiceMeta> ring = new TreeMap<>();
        for (ServiceMeta meta : instances) {
            for (int i = 0; i < VIRTUAL_NODES; i++) {
                ring.put(hash(meta.address() + "#" + i), meta);
            }
        }
        return ring;
    }

    private static String signature(List<ServiceMeta> instances) {
        StringJoiner joiner = new StringJoiner("|");
        instances.stream().map(ServiceMeta::address).sorted().forEach(joiner::add);
        return joiner.toString();
    }

    private static long hash(String key) {
        try {
            byte[] bytes = MessageDigest.getInstance("MD5").digest(key.getBytes(StandardCharsets.UTF_8));
            long result = 0;
            for (int i = 0; i < 8; i++) {
                result = (result << 8) | (bytes[i] & 0xFFL);
            }
            return result;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 unavailable", e);
        }
    }
}
