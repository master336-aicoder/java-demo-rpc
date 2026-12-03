package com.demo.rpc.core.serialization;

import com.demo.rpc.common.protocol.RpcProtocol;
import com.demo.rpc.common.protocol.RpcRequest;
import com.demo.rpc.common.protocol.RpcResponse;
import com.demo.rpc.common.serialization.Serializer;
import com.demo.rpc.common.serialization.SerializerManager;
import com.demo.rpc.common.protocol.UserProto;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 覆盖三种序列化器，重点验证泛型返回类型能正确还原。 */
class SerializerTest {

    @Test
    void jsonShouldRoundTripRequestWithClassArray() throws Exception {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.JSON);
        RpcRequest request = new RpcRequest("r-1", "UserService", "hello",
                new Class<?>[]{String.class, int.class}, new Object[]{"Tom", 18});
        byte[] data = serializer.serialize(request);
        RpcRequest decoded = serializer.deserialize(data, RpcRequest.class);
        assertThat(decoded.getInterfaceName()).isEqualTo("UserService");
        assertThat(decoded.getParameterTypes()).containsExactly(String.class, int.class);
        assertThat(decoded.getParameters()).containsExactly("Tom", 18);
    }

    @Test
    void jsonShouldRestoreGenericReturnType() throws Exception {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.JSON);
        Type type = getClass().getDeclaredMethod("typedMethod").getGenericReturnType();
        byte[] data = serializer.serialize(List.of(Map.of("id", 1, "name", "张三")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = serializer.deserialize(data, type);
        assertThat(result).hasSize(1);
        assertThat(result.get(0).get("name")).isEqualTo("张三");
    }

    @SuppressWarnings("unused")
    private List<Map<String, Object>> typedMethod() {
        return null;
    }

    @Test
    void protobufShouldRoundTripGeneratedMessage() throws Exception {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.PROTOBUF);
        UserProto msg = UserProto.newBuilder()
                .setId(7)
                .setName("王五")
                .setAge(41)
                .build();
        byte[] data = serializer.serialize(msg);
        Object decoded = serializer.deserialize(data, UserProto.class);
        assertThat(decoded).isEqualTo(msg);
    }

    @Test
    void protobufShouldRoundTripRpcEnvelope() throws Exception {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.PROTOBUF);
        RpcRequest request = new RpcRequest("r-2", "UserService", "getUser",
                new Class<?>[]{long.class}, new Object[]{99L});
        byte[] data = serializer.serialize(request);
        RpcRequest decoded = serializer.deserialize(data, RpcRequest.class);
        assertThat(decoded.getRequestId()).isEqualTo("r-2");
        assertThat(decoded.getParameterTypes()).containsExactly(long.class);
        assertThat(decoded.getParameters()[0]).isEqualTo(99L);
    }

    @Test
    void protobufShouldRejectArbitraryPojo() {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.PROTOBUF);
        assertThatThrownBy(() -> serializer.serialize(new Object()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("需要 schema");
    }

    @Test
    void jdkSerializerShouldRoundTrip() throws Exception {
        Serializer serializer = SerializerManager.get(RpcProtocol.Serializer.JDK);
        RpcResponse response = RpcResponse.ok("r-3", "payload".getBytes(), 12L);
        byte[] data = serializer.serialize(response);
        RpcResponse decoded = serializer.deserialize(data, RpcResponse.class);
        assertThat(decoded.getRequestId()).isEqualTo("r-3");
        assertThat(new String(decoded.getDataBytes())).isEqualTo("payload");
    }
}
