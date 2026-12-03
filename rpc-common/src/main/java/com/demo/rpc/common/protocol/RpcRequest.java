package com.demo.rpc.common.protocol;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;

/** RPC 请求体：接口名 + 方法名 + 参数类型 + 实参。 */
public class RpcRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    private String requestId;
    private String interfaceName;
    private String methodName;
    private Class<?>[] parameterTypes;
    private Object[] parameters;
    private long createTime = System.currentTimeMillis();

    public RpcRequest() {
    }

    public RpcRequest(String requestId, String interfaceName, String methodName,
                      Class<?>[] parameterTypes, Object[] parameters) {
        this.requestId = requestId;
        this.interfaceName = interfaceName;
        this.methodName = methodName;
        this.parameterTypes = parameterTypes;
        this.parameters = parameters;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public String getInterfaceName() {
        return interfaceName;
    }

    public void setInterfaceName(String interfaceName) {
        this.interfaceName = interfaceName;
    }

    public String getMethodName() {
        return methodName;
    }

    public void setMethodName(String methodName) {
        this.methodName = methodName;
    }

    public Class<?>[] getParameterTypes() {
        return parameterTypes;
    }

    public void setParameterTypes(Class<?>[] parameterTypes) {
        this.parameterTypes = parameterTypes;
    }

    public Object[] getParameters() {
        return parameters;
    }

    public void setParameters(Object[] parameters) {
        this.parameters = parameters;
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "RpcRequest{" +
                "requestId='" + requestId + '\'' +
                ", interfaceName='" + interfaceName + '\'' +
                ", methodName='" + methodName + '\'' +
                ", parameterTypes=" + Arrays.toString(parameterTypes) +
                ", parameters=" + Arrays.deepToString(parameters) +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RpcRequest that)) {
            return false;
        }
        return createTime == that.createTime
                && Objects.equals(requestId, that.requestId)
                && Objects.equals(interfaceName, that.interfaceName)
                && Objects.equals(methodName, that.methodName)
                && Arrays.equals(parameterTypes, that.parameterTypes)
                && Arrays.deepEquals(parameters, that.parameters);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(requestId, interfaceName, methodName, createTime);
        result = 31 * result + Arrays.hashCode(parameterTypes);
        result = 31 * result + Arrays.deepHashCode(parameters);
        return result;
    }
}
