package com.demo.rpc.common.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;

import java.util.EnumMap;
import java.util.Map;

/** 序列化算法注册表。 */
public final class SerializerManager {

    private static final Map<RpcProtocol.Serializer, Serializer> REGISTRY = new EnumMap<>(RpcProtocol.Serializer.class);

    static {
        register(new JdkSerializer());
        register(new JsonSerializer());
        register(new ProtobufSerializer());
    }

    private SerializerManager() {
    }

    public static void register(Serializer serializer) {
        REGISTRY.put(serializer.type(), serializer);
    }

    public static Serializer get(RpcProtocol.Serializer type) {
        Serializer serializer = REGISTRY.get(type);
        if (serializer == null) {
            throw new IllegalStateException("未注册的序列化器: " + type);
        }
        return serializer;
    }
}
