package com.demo.rpc.core.registry;

import java.util.Objects;

/** 服务实例元数据。weight 用于加权负载均衡，disabled 用于优雅下线。 */
public class ServiceMeta {

    private final String serviceName;
    private final String host;
    private final int port;
    private final int weight;
    private volatile boolean disabled;

    public ServiceMeta(String serviceName, String host, int port) {
        this(serviceName, host, port, 10);
    }

    public ServiceMeta(String serviceName, String host, int port, int weight) {
        this.serviceName = Objects.requireNonNull(serviceName, "serviceName");
        this.host = Objects.requireNonNull(host, "host");
        // port=0 用于测试中的动态端口分配（注册时会被替换为实际端口）
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("invalid port: " + port);
        }
        this.port = port;
        this.weight = Math.max(1, weight);
    }

    public String address() {
        return host + ":" + port;
    }

    public String getServiceName() {
        return serviceName;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public int getWeight() {
        return weight;
    }

    public boolean isDisabled() {
        return disabled;
    }

    public void setDisabled(boolean disabled) {
        this.disabled = disabled;
    }

    @Override
    public String toString() {
        return "ServiceMeta{" +
                "serviceName='" + serviceName + '\'' +
                ", address='" + address() + '\'' +
                ", weight=" + weight +
                ", disabled=" + disabled +
                '}';
    }
}
