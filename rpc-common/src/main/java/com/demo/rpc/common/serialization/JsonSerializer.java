package com.demo.rpc.common.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.lang.reflect.Type;

/**
 * Jackson JSON：跨语言友好、可读性好，但类型信息需额外携带。
 * 这里通过 {@link Type} 还原泛型，避免把 List&lt;User&gt; 反序列化成 List&lt;LinkedHashMap&gt;。
 */
public class JsonSerializer implements Serializer {

    private final ObjectMapper mapper = new ObjectMapper()
            // 向前兼容：新增字段不会让旧客户端反序列化失败
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public RpcProtocol.Serializer type() {
        return RpcProtocol.Serializer.JSON;
    }

    @Override
    public byte[] serialize(Object object) throws Exception {
        return mapper.writeValueAsBytes(object);
    }

    @Override
    public <T> T deserialize(byte[] data, Type type) throws Exception {
        if (data == null || data.length == 0) {
            return null;
        }
        if (type == null || type == Void.class || type == void.class) {
            return null;
        }
        JavaType javaType = mapper.getTypeFactory().constructType(type);
        return mapper.readValue(data, javaType);
    }
}
