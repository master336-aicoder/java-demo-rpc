package com.demo.rpc.core.registry;

import java.util.List;

/** 服务发现：按接口名拿到可用实例列表。 */
public interface ServiceDiscovery {

    List<ServiceMeta> discover(String serviceName);
}
