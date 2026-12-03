package com.demo.rpc.common.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;

import java.lang.reflect.Type;

/**
 * 序列化 SPI。新增算法（Hessian/Kryo/Protostuff）只需实现此接口并注册到 {@link SerializerManager}，
 * 协议头 1 字节 code 决定双端使用同一个实现。
 */
public interface Serializer {

    RpcProtocol.Serializer type();

    byte[] serialize(Object object) throws Exception;

    /**
     * @param data 字节数组
     * @param type 目标类型。可能是 Class，也可能是 ParameterizedType（如 List&lt;User&gt;）
     */
    <T> T deserialize(byte[] data, Type type) throws Exception;
}
