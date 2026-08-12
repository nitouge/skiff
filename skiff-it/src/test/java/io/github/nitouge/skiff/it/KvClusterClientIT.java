package io.github.nitouge.skiff.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import io.github.nitouge.skiff.client.SkiffClient;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.rpc.NettyRaftServer;
import io.github.nitouge.skiff.rpc.NettyRaftTransport;
import io.github.nitouge.skiff.statemachine.EngineApplyBatchSink;
import io.github.nitouge.skiff.statemachine.KvCommandService;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 端到端验收：3节点真实TCP集群 + 持久化KvStateMachine，经 {@link SkiffClient}（LeaderCache/redirect-not-proxy/backoff）
 * 做SET/GET/DEL——客户端连任意节点都能被透明重定向到leader；已提交KV在<b>整个集群重启</b>后存活（RocksDB持久化 + 回放）。
 */
class KvClusterClientIT {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    private record Member(
            RaftNode raft, NettyRaftServer server, NettyRaftTransport transport, StorageEngine engine) {}

    @Test
    void clientReadWriteDeleteAndSurvivesFullClusterRestart(@TempDir Path base) throws Exception {
        int[] ports = freePorts(3);
        ClusterConfig cluster = clusterOf(ports);
        List<Path> dirs = new ArrayList<>();
        for (String id : IDS) {
            dirs.add(base.resolve(id));
        }

        // --- 生命周期1：SET/GET/DEL（客户端透明找到leader）---
        List<Member> members = startCluster(cluster, ports, dirs);
        try (SkiffClient client = new SkiffClient(cluster)) {
            client.set(b("k"), b("v")).get(15, TimeUnit.SECONDS);
            assertThat(get(client, "k")).contains("v");

            client.delete(b("k")).get(15, TimeUnit.SECONDS);
            assertThat(client.get(b("k")).get(15, TimeUnit.SECONDS)).isEmpty();

            client.set(b("persisted"), b("survives")).get(15, TimeUnit.SECONDS);
        } finally {
            stopCluster(members);
        }

        // --- 生命周期2：整个集群从相同目录重启，已提交KV仍可读 ---
        List<Member> restarted = startCluster(cluster, ports, dirs);
        try (SkiffClient client = new SkiffClient(cluster)) {
            assertThat(get(client, "persisted")).as("已提交KV在整集群重启后存活").contains("survives");
        } finally {
            stopCluster(restarted);
        }
    }

    // --- cluster wiring -------------------------------------------------------

    private static List<Member> startCluster(ClusterConfig cluster, int[] ports, List<Path> dirs) {
        List<Member> members = new ArrayList<>();
        for (int i = 0; i < IDS.size(); i++) {
            NodeId id = NodeId.of(IDS.get(i));
            StorageEngine engine = new RocksDbStorageEngine();
            engine.open(StorageOptions.createAt(dirs.get(i)));
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            StorageRaftLog log = new StorageRaftLog(engine, meta);
            KvStateMachine sm = new KvStateMachine(engine);
            NettyRaftTransport transport = new NettyRaftTransport(id, cluster);
            RaftNode node =
                    new RaftNode(
                            id,
                            cluster,
                            log,
                            meta,
                            sm,
                            transport,
                            new SingleThreadRaftScheduler(id.value()),
                            SystemClock.INSTANCE,
                            RaftTiming.defaults(),
                            100L + i,
                            new EngineApplyBatchSink(engine));
            NettyRaftServer server = new NettyRaftServer(ports[i], node, new KvCommandService(node, sm));
            members.add(new Member(node, server, transport, engine));
        }
        for (Member m : members) {
            m.server().start();
        }
        for (Member m : members) {
            m.raft().start();
        }
        return members;
    }

    private static void stopCluster(List<Member> members) {
        for (Member m : members) {
            m.raft().stop();
            m.server().close();
            m.transport().close();
            m.engine().close();
        }
    }

    private static Optional<String> get(SkiffClient client, String key) throws Exception {
        return client.get(b(key)).get(15, TimeUnit.SECONDS).map(KvClusterClientIT::str);
    }

    private static ClusterConfig clusterOf(int[] ports) {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        for (int i = 0; i < IDS.size(); i++) {
            peers.put(NodeId.of(IDS.get(i)), new Endpoint("127.0.0.1", ports[i]));
        }
        return new ClusterConfig(peers);
    }

    private static int[] freePorts(int n) throws IOException {
        ServerSocket[] sockets = new ServerSocket[n];
        int[] ports = new int[n];
        for (int i = 0; i < n; i++) {
            sockets[i] = new ServerSocket(0);
            ports[i] = sockets[i].getLocalPort();
        }
        for (ServerSocket s : sockets) {
            s.close();
        }
        return ports;
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
