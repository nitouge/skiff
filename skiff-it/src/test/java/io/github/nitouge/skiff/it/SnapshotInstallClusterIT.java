package io.github.nitouge.skiff.it;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.rpc.NettyRaftServer;
import io.github.nitouge.skiff.rpc.NettyRaftTransport;
import io.github.nitouge.skiff.statemachine.EngineApplyBatchSink;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 端到端验收（真实Netty + RocksDB）：leader在某follower缺席期间提交大量数据并<b>压缩log</b>；该
 * follower之后上线时，其所需entry已被丢弃，只能经 <b>InstallSnapshot</b>（分块、真实TCP）重新加入并收敛。
 * 验证 {@code NettyRaftTransport.installSnapshot} 线上路径 + {@code KvStateMachine} 的RocksDB快照序列化。
 */
class SnapshotInstallClusterIT {

    private static final List<String> IDS = List.of("n1", "n2", "n3");
    private static final int SNAPSHOT_THRESHOLD = 4;

    private record Member(
            RaftNode raft, NettyRaftServer server, NettyRaftTransport transport, StorageEngine engine,
            KvStateMachine sm) {
    }

    @Test
    void absentFollowerCatchesUpViaInstallSnapshotOverNetty(@TempDir Path base) throws Exception {
        int[] ports = freePorts(3);
        ClusterConfig cluster = clusterOf(ports);
        List<Member> members = buildCluster(cluster, ports, base);
        try {
            // 所有节点的server都起来（n3的server需能接收InstallSnapshot），但n3的raft暂不启动。
            for (Member m : members) {
                m.server().start();
            }
            members.get(0).raft().start();
            members.get(1).raft().start();

            // n1+n2构成quorum：选主，提交12条写，触发压缩。
            Member leader = awaitLeader(members.subList(0, 2));
            for (int i = 0; i < 12; i++) {
                leader.raft().propose(set("k" + i, "v" + i)).get(15, TimeUnit.SECONDS);
            }
            assertThat(leader.raft().firstLogIndex()).as("leader已压缩log").isGreaterThan(1L);
            long target = leader.raft().lastApplied();

            // n3上线：log为空，leader的firstLogIndex已越过它 -> 只能InstallSnapshot。
            Member late = members.get(2);
            late.raft().start();
            awaitCondition(
                    () -> late.raft().lastApplied() >= target && late.raft().firstLogIndex() > 1,
                    20_000,
                    "late follower经InstallSnapshot追平");

            assertThat(late.raft().firstLogIndex()).as("follower装了快照，log从快照之后重新编号").isGreaterThan(1L);
            assertThat(get(late, "k0")).contains("v0");
            assertThat(get(late, "k11")).contains("v11");
        } finally {
            stopCluster(members);
        }
    }

    // --- cluster wiring -------------------------------------------------------

    private static List<Member> buildCluster(ClusterConfig cluster, int[] ports, Path base) {
        List<Member> members = new ArrayList<>();
        for (int i = 0; i < IDS.size(); i++) {
            NodeId id = NodeId.of(IDS.get(i));
            StorageEngine engine = new RocksDbStorageEngine();
            engine.open(StorageOptions.createAt(base.resolve(id.value())));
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
            node.setSnapshotThreshold(SNAPSHOT_THRESHOLD); // start()前调低以触发压缩
            members.add(new Member(node, new NettyRaftServer(ports[i], node), transport, engine, sm));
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

    private static Member awaitLeader(List<Member> candidates) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (Member m : candidates) {
                if (m.raft().role() == Role.LEADER) {
                    return m;
                }
            }
            Thread.sleep(100);
        }
        throw new AssertionError("no leader elected");
    }

    private static void awaitCondition(java.util.function.BooleanSupplier cond, long timeoutMs, String what)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("timed out waiting: " + what);
    }

    private static Optional<String> get(Member m, String key) {
        return m.sm().get(key.getBytes(StandardCharsets.UTF_8)).map(b -> new String(b, StandardCharsets.UTF_8));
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

    private static byte[] set(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }
}
