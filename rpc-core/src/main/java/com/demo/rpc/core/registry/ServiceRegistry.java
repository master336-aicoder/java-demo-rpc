package com.demo.rpc.core.registry;

import java.util.List;

/**
 * 服务注册中心抽象。示例提供内存实现；生产可替换为 Nacos/Zookeeper/Etcd 实现，
 * 客户端侧只需依赖此接口与 {@link ServiceDiscovery}。
 */
public interface ServiceRegistry extends ServiceDiscovery {

    /** 注册（幂等：同一 address 重复注册覆盖元数据）。 */
    void register(ServiceMeta meta);

    /** 注销。 */
    void unregister(ServiceMeta meta);

    /** 续约心跳，返回是否仍然有效。 */
    boolean renew(String serviceName, String host, int port);

    /** 注册表快照（仅用于演示与监控）。 */
    List<ServiceMeta> snapshot();
}
