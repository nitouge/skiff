package io.github.nitouge.skiff.common;

import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 节点启动（bootstrap）时所用的静态成员视图。
 *
 * <p>成员信息从复制的log中读取（初始配置会被物化为第一条 {@code CONFIG} entry）；
 * 本类型仅用于为该bootstrap提供种子数据。
 *
 * @param peers 不可变、保序的成员视图（构造时做防御性拷贝）。
 */
public record ClusterConfig(Map<NodeId, Endpoint> peers) {

    public ClusterConfig(Map<NodeId, Endpoint> peers) {
        Objects.requireNonNull(peers, "peers");
        if (peers.isEmpty()) {
            throw new IllegalArgumentException("cluster must have at least one peer");
        }
        // 保留声明顺序以实现确定性的迭代（共识中不使用HashMap的顺序）。
        this.peers = Collections.unmodifiableMap(new LinkedHashMap<>(peers));
    }

    /**
     * 解析 {@code id=host:port,id=host:port,...} 为 {@link ClusterConfig}（保持声明顺序）。
     *
     * <p>server侧从properties的 {@code cluster.peers}、client侧从连接串都走此工厂——把
     * "成员表字符串 → 数据结构"这一纯解析集中一处，避免多模块各写一份（无业务语义、无网络依赖，故落在common）。
     *
     * @throws IllegalArgumentException 条目非 {@code id=host:port} 形态、id重复，或host:port非法
     */
    public static ClusterConfig parse(String spec) {
        return new ClusterConfig(parsePeerMap(spec));
    }

    /** 解析 {@code id=host:port,id=host:port,...} 为有序map（peers与respPeers共用）。 */
    public static Map<NodeId, Endpoint> parsePeerMap(String spec) {
        Objects.requireNonNull(spec, "spec");
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        for (String entry : spec.split(",")) {
            if (StringUtils.isBlank(entry)) {
                continue;
            }
            int eq = entry.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException("expected id=host:port, got: " + entry);
            }
            NodeId id = NodeId.of(entry.substring(0, eq).trim());
            Endpoint ep = Endpoint.parse(entry.substring(eq + 1).trim());
            if (peers.put(id, ep) != null) {
                throw new IllegalArgumentException("duplicate peer id: " + id);
            }
        }
        if (MapUtils.isEmpty(peers)) {
            throw new IllegalArgumentException("no peers parsed from: " + spec);
        }
        return peers;
    }

    public Set<NodeId> nodeIds() {
        return peers.keySet();
    }

    public Endpoint endpointOf(NodeId id) {
        Endpoint e = peers.get(id);
        if (e == null) {
            throw new IllegalArgumentException("unknown node: " + id);
        }
        return e;
    }

    public boolean contains(NodeId id) {
        return peers.containsKey(id);
    }

    public int size() {
        return peers.size();
    }

    /** 该成员配置下的quorum大小（法定多数）。 */
    public int quorum() {
        return peers.size() / 2 + 1;
    }

    /** 返回不可变的成员映射视图（保持声明顺序）。 */
    @Override
    public Map<NodeId, Endpoint> peers() {
        return peers;
    }

    @Override
    public String toString() {
        return "ClusterConfig: " + peers;
    }
}
