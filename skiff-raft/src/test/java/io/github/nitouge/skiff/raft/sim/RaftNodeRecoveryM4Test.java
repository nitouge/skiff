package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 验收标准：在RocksDB存储上驱动RaftNode，<b>销毁并从同一目录重建</b>节点对象后：
 *
 * <ul>
 *   <li>持久化状态（term/vote/log）在节点构造时即恢复；已提交命令存活，状态机经回放重建。
 *   <li>选举中途投出的票被持久化——重启后不对另一候选者重复投票（防double-vote）。
 * </ul>
 *
 * <p>仍基于确定性sim调度器（无真实网络）；“崩溃”以stop + close + 用新对象重开同一目录来模拟。
 */
class RaftNodeRecoveryM4Test {

    @Test
    void persistentStateAndCommittedDataSurviveNodeRecreate(@TempDir Path dir) {
        ClusterConfig cluster = singleNodeCluster();
        long termBeforeCrash;

        // --- 生命周期1：选举并提交命令 ---
        StorageEngine engine = openEngine(dir);
        try {
            SimulatedClock clock = new SimulatedClock(0);
            SimScheduler scheduler = new SimScheduler(clock);
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            RaftNode n1 = buildNode(cluster, new StorageRaftLog(engine, meta), meta, scheduler, clock);
            n1.start();
            scheduler.drainReady();
            advanceUntilLeader(scheduler, clock, n1);
            assertThat(n1.role()).isEqualTo(Role.LEADER);

            propose(scheduler, n1, set("a", "1"));
            propose(scheduler, n1, set("b", "2"));
            assertThat(n1.lastLogIndex()).isEqualTo(3L); // NOOP(1) + SET a(2) + SET b(3)
            assertThat(n1.commitIndex()).isEqualTo(3L);
            termBeforeCrash = n1.currentTerm();
            n1.stop();
        } finally {
            engine.close();
        }

        // --- 生命周期2：销毁后从同一目录重建 ---
        engine = openEngine(dir);
        try {
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            StorageRaftLog log = new StorageRaftLog(engine, meta);
            // 构造时即从磁盘恢复持久化状态。
            assertThat(meta.currentTerm()).as("term恢复").isEqualTo(termBeforeCrash);
            assertThat(log.lastLogIndex()).as("log恢复").isEqualTo(3L);
            assertThat(log.termAt(3)).isEqualTo(termBeforeCrash);

            SimulatedClock clock = new SimulatedClock(0);
            SimScheduler scheduler = new SimScheduler(clock);
            RaftNode n1 = buildNode(cluster, log, meta, scheduler, clock);
            n1.start();
            scheduler.drainReady();
            advanceUntilLeader(scheduler, clock, n1); // 重新当选 → 提交当前term NOOP → 连带提交旧entry → 回放

            assertThat(n1.currentTerm()).as("续接：term推进").isGreaterThan(termBeforeCrash);
            InMemoryKvStateMachine sm = (InMemoryKvStateMachine) n1.stateMachine();
            assertThat(sm.get(ByteString.copyFromUtf8("a")).map(ByteString::toStringUtf8))
                    .as("已提交KV经回放恢复")
                    .contains("1");
            assertThat(sm.get(ByteString.copyFromUtf8("b")).map(ByteString::toStringUtf8)).contains("2");
            n1.stop();
        } finally {
            engine.close();
        }
    }

    @Test
    void persistentVotePreventsDoubleVoteAcrossRestart(@TempDir Path dir) {
        ClusterConfig cluster = threeNodeCluster();

        // --- 生命周期1：在term 5把票投给n2 ---
        StorageEngine engine = openEngine(dir);
        try {
            SimulatedClock clock = new SimulatedClock(0);
            SimScheduler scheduler = new SimScheduler(clock);
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            RaftNode n1 = buildNode(cluster, new StorageRaftLog(engine, meta), meta, scheduler, clock);
            n1.start();
            scheduler.drainReady();
            var granted = n1.handleRequestVote(requestVote(5, "n2"));
            scheduler.drainReady();
            assertThat(granted.join().getVoteGranted()).isTrue();
            n1.stop();
        } finally {
            engine.close();
        }

        // --- 生命周期2：重启后绝不在term 5改投他人 ---
        engine = openEngine(dir);
        try {
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            StorageRaftLog log = new StorageRaftLog(engine, meta);
            assertThat(meta.currentTerm()).isEqualTo(5L);
            assertThat(meta.votedFor()).as("投票已持久化").isEqualTo("n2");

            SimulatedClock clock = new SimulatedClock(0);
            SimScheduler scheduler = new SimScheduler(clock);
            RaftNode n1 = buildNode(cluster, log, meta, scheduler, clock);
            n1.start();
            scheduler.drainReady(); // 不推进时间 → 不触发选举

            var toN3 = n1.handleRequestVote(requestVote(5, "n3"));
            scheduler.drainReady();
            assertThat(toN3.join().getVoteGranted()).as("term5已投n2，拒绝n3").isFalse();

            var toN2Again = n1.handleRequestVote(requestVote(5, "n2"));
            scheduler.drainReady();
            assertThat(toN2Again.join().getVoteGranted()).as("同一候选者幂等").isTrue();
            n1.stop();
        } finally {
            engine.close();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static StorageEngine openEngine(Path dir) {
        RocksDbStorageEngine engine = new RocksDbStorageEngine();
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    private static RaftNode buildNode(
            ClusterConfig cluster,
            StorageRaftLog log,
            StorageRaftMeta meta,
            SimScheduler scheduler,
            SimulatedClock clock) {
        SimNetwork network = new SimNetwork(scheduler);
        RaftNode node =
                new RaftNode(
                        NodeId.of("n1"),
                        cluster,
                        log,
                        meta,
                        new InMemoryKvStateMachine(),
                        new SimTransport(network, NodeId.of("n1")),
                        scheduler,
                        clock,
                        RaftTiming.defaults(),
                        1L);
        network.register(NodeId.of("n1"), node);
        return node;
    }

    private static void advanceUntilLeader(SimScheduler scheduler, SimulatedClock clock, RaftNode node) {
        long cap = clock.nowNanos() + Duration.ofSeconds(2).toNanos();
        while (node.role() != Role.LEADER && scheduler.runNextTimer(cap)) {
            // 推进定时器直到当选
        }
    }

    private static void propose(SimScheduler scheduler, RaftNode node, byte[] command) {
        node.propose(command);
        scheduler.drainReady();
    }

    private static ClusterConfig singleNodeCluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        return new ClusterConfig(peers);
    }

    private static ClusterConfig threeNodeCluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        peers.put(NodeId.of("n2"), new Endpoint("127.0.0.1", 7002));
        peers.put(NodeId.of("n3"), new Endpoint("127.0.0.1", 7003));
        return new ClusterConfig(peers);
    }

    private static RequestVoteRequest requestVote(long term, String candidate) {
        return RequestVoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId(candidate)
                .setLastLogIndex(0)
                .setLastLogTerm(0)
                .setPreVote(false)
                .build();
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
