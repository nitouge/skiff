package io.github.nitouge.skiff.server;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftTiming;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * 静态节点配置。权威的成员信息从复制的log中读取；此处仅用于引导启动（bootstrap）的初始种子。
 *
 * <p>Properties 格式：
 *
 * <pre>
 *   node.id        = n1
 *   node.dataDir   = D:/skiff-data/n1
 *   node.respPort  = 6380
 *   node.adminPort = 9001
 *   raft.electionMinMillis  = 150   # 选举超时下限(随机区间起点)
 *   raft.electionMaxMillis  = 300   # 选举超时上限(随机区间终点)
 *   raft.heartbeatMillis    = 50    # leader→follower心跳间隔;须≤electionMin/3否则集群会频繁重选
 *   cluster.peers  = n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
 * </pre>
 */
public record NodeConfig(
        NodeId selfId,
        ClusterConfig cluster,
        Path dataDir,
        int respPort,
        // 轻量HTTP管理端点(查询leader/status/metrics/健康探针)；与raft/resp端口互斥。
        int adminPort,
        String storageEngine,
        // 各节点的RESP监听地址；仅在非leader收到写请求需告知客户端重定向时使用，可为空。
        Map<NodeId, Endpoint> respPeers,
        // Raft计时:心跳间隔/选举超时区间(默认50/150/300ms);须满足heartbeat ≤ electionMin/3否则频繁重选。
        RaftTiming raftTiming,
        // 运行时加入（join）模式：以空bootstrap配置启动、由leader把本节点加入复制配置。
        boolean join) {

    public NodeConfig {
        Objects.requireNonNull(selfId, "selfId");
        Objects.requireNonNull(cluster, "cluster");
        Objects.requireNonNull(dataDir, "dataDir");
        if (!cluster.contains(selfId)) {
            throw new IllegalArgumentException("self " + selfId + " not in cluster " + cluster.nodeIds());
        }
        if (respPort < 1 || respPort > 65535) {
            throw new IllegalArgumentException("respPort out of range: " + respPort);
        }
        if (adminPort < 0 || adminPort > 65535) {
            throw new IllegalArgumentException("adminPort out of range: " + adminPort);
        }
        // 配置校验：admin端口不得与Raft/RESP端口冲突（否则两个监听器抢同一端口）。
        Endpoint selfRaft = cluster.endpointOf(selfId);
        if (selfRaft.port() == respPort) {
            throw new IllegalArgumentException("respPort " + respPort + " collides with self raft port " + selfRaft);
        }
        if (adminPort != 0) { // 0 = OS分配,仅供测试
            if (adminPort == selfRaft.port()) {
                throw new IllegalArgumentException("adminPort " + adminPort + " collides with self raft port " + selfRaft);
            }
            if (adminPort == respPort) {
                throw new IllegalArgumentException("adminPort " + adminPort + " collides with self resp port " + respPort);
            }
        }
        if (StringUtils.isBlank(storageEngine)) {
            throw new IllegalArgumentException("storageEngine must be 'rocksdb' or 'lsm'");
        }
        Objects.requireNonNull(raftTiming, "raftTiming");
        respPeers = respPeers == null ? Map.of() : Map.copyOf(respPeers); // 防御性拷贝；可选，允许为空
    }

    public static NodeConfig fromProperties(Properties p) {
        NodeId self = NodeId.of(require(p, "node.id"));
        Path dataDir = Path.of(p.getProperty("node.dataDir", "data/" + self.value()));
        int respPort = Integer.parseInt(p.getProperty("node.respPort", "6380"));
        int adminPort = Integer.parseInt(p.getProperty("node.adminPort", String.valueOf(defaultAdminPort(self))));
        // 配置翻转：storageEngine=rocksdb|lsm决定运行时引擎，Raft代码零改动。
        String engine = p.getProperty("node.storageEngine", "rocksdb").trim();
        ClusterConfig cluster = ClusterConfig.parse(require(p, "cluster.peers"));
        Map<NodeId, Endpoint> respPeers = new LinkedHashMap<>();
        String respSpec = p.getProperty("cluster.respPeers");
        if (StringUtils.isNoneBlank(respSpec)) {
            respPeers.putAll(ClusterConfig.parsePeerMap(respSpec));
        }
        // node.join=true → 以空bootstrap配置启动（运行时加入集群的新节点），cluster.peers仅需含自身。
        boolean join = Boolean.parseBoolean(p.getProperty("node.join", "false"));
        // Raft计时参数(毫秒);构造器会校验heartbeat ≤ electionMin/3,不满足直接启动失败(fail-fast)。
        long electionMin = Long.parseLong(p.getProperty("raft.electionMinMillis", "150"));
        long electionMax = Long.parseLong(p.getProperty("raft.electionMaxMillis", "300"));
        long heartbeat = Long.parseLong(p.getProperty("raft.heartbeatMillis", "50"));
        RaftTiming timing = RaftTiming.ofMillis(electionMin, electionMax, heartbeat);
        return new NodeConfig(self, cluster, dataDir, respPort, adminPort, engine, respPeers, timing, join);
    }

    /**
     * 集群(n1/n2/n3)的约定admin端口;其它节点ID未约定则返回0(由OS分配)，
     * 测试可在{@code adminPort=0}时拿到boundPort()。生产应显式配置。
     */
    private static int defaultAdminPort(NodeId self) {
        return switch (self.value()) {
            case "n1" -> 9001;
            case "n2" -> 9002;
            case "n3" -> 9003;
            default -> 0;
        };
    }

    public static NodeConfig load(Path propertiesFile) {
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(propertiesFile)) {
            p.load(in);
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot read config: " + propertiesFile, e);
        }
        return fromProperties(p);
    }

    private static String require(Properties p, String key) {
        String value = p.getProperty(key);
        if (StringUtils.isBlank(value)) {
            throw new IllegalArgumentException("missing required config: " + key);
        }
        return value.trim();
    }
}
