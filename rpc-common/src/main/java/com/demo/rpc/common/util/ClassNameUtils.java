package com.demo.rpc.common.util;

import java.util.Map;

/** Class 名与 Class 对象互转，正确处理 8 种基本类型。 */
public final class ClassNameUtils {

    private static final Map<String, Class<?>> PRIMITIVES = Map.of(
            "boolean", boolean.class,
            "byte", byte.class,
            "char", char.class,
            "short", short.class,
            "int", int.class,
            "long", long.class,
            "float", float.class,
            "double", double.class,
            "void", void.class);

    private ClassNameUtils() {
    }

    public static String name(Class<?> clazz) {
        return clazz.getName();
    }

    public static Class<?> forName(String name) throws ClassNotFoundException {
        Class<?> primitive = PRIMITIVES.get(name);
        if (primitive != null) {
            return primitive;
        }
        return Class.forName(name);
    }
}
