package io.github.nitouge.skiff.common;

import java.util.Objects;

/**
 * Skiff节点在集群内的稳定标识（例如 {@code "n1"}）。
 *
 * <p>作为record，其值相等的 {@code equals}/{@code hashCode} 使其可直接用作集群成员、
 * 传输路由（transport routing）等处的Map键。约束 {@code value} 非空且非空白。
 */
public record NodeId(String value) {

    public NodeId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("NodeId must not be blank");
        }
    }

    public static NodeId of(String value) {
        return new NodeId(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
