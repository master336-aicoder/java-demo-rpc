package com.demo.rpc.common.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Type;

/**
 * JDK 原生序列化：零依赖、能保留泛型，但跨语言不可用、体积大、存在反序列化安全风险。
 * 仅在受信内网且双端均为 JVM 时使用。
 */
public class JdkSerializer implements Serializer {

    @Override
    public RpcProtocol.Serializer type() {
        return RpcProtocol.Serializer.JDK;
    }

    @Override
    public byte[] serialize(Object object) throws Exception {
        if (object == null) {
            return new byte[0];
        }
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(object);
            oos.flush();
            return bos.toByteArray();
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T deserialize(byte[] data, Type type) throws Exception {
        if (data == null || data.length == 0) {
            return null;
        }
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(data))) {
            return (T) ois.readObject();
        }
    }
}
