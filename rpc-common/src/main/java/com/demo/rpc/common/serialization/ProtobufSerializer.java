package com.demo.rpc.common.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.common.protocol.RpcRequest;
import com.demo.rpc.common.protocol.RpcResponse;
import com.demo.rpc.common.protocol.RpcRequestProto;
import com.demo.rpc.common.protocol.RpcResponseProto;
import com.google.protobuf.BoolValue;
import com.google.protobuf.ByteString;
import com.google.protobuf.BytesValue;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.FloatValue;
import com.google.protobuf.Int32Value;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;

import java.lang.reflect.Type;

/**
 * Protobuf 序列化：schema 驱动，紧凑且跨语言。
 *
 * <p>支持三类值：</p>
 * <ol>
 *   <li>{@link Message}：.proto 生成的类（业务对象推荐）</li>
 *   <li>RPC 信封 {@link RpcRequest}/{@link RpcResponse}：转为 RpcRequestProto/RpcResponseProto</li>
 *   <li>常见标量：用 well-known wrappers 承载</li>
 * </ol>
 * 其他 POJO 明确失败并提示改用 JSON 或定义 .proto —— Protobuf 不能像 JSON 那样反射任意对象，
 * 这是设计取舍，不静默降级，避免双端协议漂移。
 */
public class ProtobufSerializer implements Serializer {

    @Override
    public RpcProtocol.Serializer type() {
        return RpcProtocol.Serializer.PROTOBUF;
    }

    @Override
    public byte[] serialize(Object object) throws Exception {
        if (object == null) {
            return new byte[0];
        }
        if (object instanceof RpcRequest request) {
            RpcRequestProto.Builder b = RpcRequestProto.newBuilder()
                    .setRequestId(request.getRequestId())
                    .setInterfaceName(request.getInterfaceName())
                    .setMethodName(request.getMethodName())
                    .setCreateTime(request.getCreateTime());
            if (request.getParameterTypes() != null) {
                for (Class<?> c : request.getParameterTypes()) {
                    b.addParameterTypes(c.getName());
                }
            }
            // 参数用 JSON 逐项编码：Protobuf 本身不保存任意 Java 对象的类型信息
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            if (request.getParameters() != null) {
                for (Object arg : request.getParameters()) {
                    b.addParameters(ByteString.copyFrom(mapper.writeValueAsBytes(arg)));
                }
            }
            return b.build().toByteArray();
        }
        if (object instanceof RpcResponse response) {
            RpcResponseProto.Builder b = RpcResponseProto.newBuilder()
                    .setRequestId(response.getRequestId())
                    .setCode(response.getCode())
                    .setMessage(response.getMessage() == null ? "" : response.getMessage())
                    .setCostMillis(response.getCostMillis());
            if (response.getDataBytes() != null) {
                b.setData(ByteString.copyFrom(response.getDataBytes()));
            }
            return b.build().toByteArray();
        }
        if (object instanceof Message message) {
            return message.toByteArray();
        }
        if (object instanceof String s) {
            return StringValue.of(s).toByteArray();
        }
        if (object instanceof Integer i) {
            return Int32Value.of(i).toByteArray();
        }
        if (object instanceof Long l) {
            return Int64Value.of(l).toByteArray();
        }
        if (object instanceof Double d) {
            return DoubleValue.of(d).toByteArray();
        }
        if (object instanceof Float f) {
            return FloatValue.of(f).toByteArray();
        }
        if (object instanceof Boolean b) {
            return BoolValue.of(b).toByteArray();
        }
        if (object instanceof byte[] bytes) {
            return BytesValue.of(ByteString.copyFrom(bytes)).toByteArray();
        }
        throw new IllegalArgumentException("Protobuf 需要 schema，无法序列化 " + object.getClass().getName()
                + "；请定义 .proto 或改用 JSON 序列化");
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T deserialize(byte[] data, Type type) throws Exception {
        if (data == null || data.length == 0) {
            return null;
        }
        Class<?> clazz = rawClass(type);
        if (clazz == null) {
            throw new IllegalArgumentException("Protobuf 反序列化需要具体目标类型，实际为 " + type);
        }
        if (clazz == RpcRequest.class) {
            RpcRequestProto p = RpcRequestProto.parseFrom(data);
            RpcRequest request = new RpcRequest();
            request.setRequestId(p.getRequestId());
            request.setInterfaceName(p.getInterfaceName());
            request.setMethodName(p.getMethodName());
            request.setCreateTime(p.getCreateTime());
            Class<?>[] types = new Class<?>[p.getParameterTypesCount()];
            for (int i = 0; i < types.length; i++) {
                types[i] = com.demo.rpc.common.util.ClassNameUtils.forName(p.getParameterTypes(i));
            }
            request.setParameterTypes(types);
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            Object[] args = new Object[p.getParametersCount()];
            for (int i = 0; i < args.length; i++) {
                args[i] = mapper.readValue(p.getParameters(i).toByteArray(), types[i]);
            }
            request.setParameters(args);
            return (T) request;
        }
        if (clazz == RpcResponse.class) {
            RpcResponseProto p = RpcResponseProto.parseFrom(data);
            RpcResponse response = new RpcResponse();
            response.setRequestId(p.getRequestId());
            response.setCode(p.getCode());
            response.setMessage(p.getMessage());
            response.setDataBytes(p.getData().toByteArray());
            response.setCostMillis(p.getCostMillis());
            return (T) response;
        }
        if (Message.class.isAssignableFrom(clazz)) {
            Message.Builder builder = (Message.Builder) clazz.getMethod("newBuilder").invoke(null);
            builder.mergeFrom(data);
            return (T) builder.build();
        }
        if (clazz == String.class) {
            return (T) StringValue.parseFrom(data).getValue();
        }
        if (clazz == Integer.class || clazz == int.class) {
            return (T) Integer.valueOf(Int32Value.parseFrom(data).getValue());
        }
        if (clazz == Long.class || clazz == long.class) {
            return (T) Long.valueOf(Int64Value.parseFrom(data).getValue());
        }
        if (clazz == Double.class || clazz == double.class) {
            return (T) Double.valueOf(DoubleValue.parseFrom(data).getValue());
        }
        if (clazz == Float.class || clazz == float.class) {
            return (T) Float.valueOf(FloatValue.parseFrom(data).getValue());
        }
        if (clazz == Boolean.class || clazz == boolean.class) {
            return (T) Boolean.valueOf(BoolValue.parseFrom(data).getValue());
        }
        if (clazz == byte[].class) {
            return (T) BytesValue.parseFrom(data).getValue().toByteArray();
        }
        throw new IllegalArgumentException("Protobuf 不支持目标类型 " + clazz.getName());
    }

    private static Class<?> rawClass(Type type) {
        if (type instanceof Class<?> c) {
            return c;
        }
        if (type instanceof java.lang.reflect.ParameterizedType p && p.getRawType() instanceof Class<?> c) {
            return c;
        }
        return null;
    }
}
