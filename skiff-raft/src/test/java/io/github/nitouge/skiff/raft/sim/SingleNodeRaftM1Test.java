package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.Role;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 验收标准（亚毫秒级、确定性）：
 *
 * <ol>
 *   <li>单节点集群选举自身并提交（其当前term的NO-OP）。
 *   <li>经leader执行的 {@code SET x 1} 在已提交的index处出现在状态机Map中。
 *   <li>相同seed复现逐字节一致的history。
 * </ol>
 */
class SingleNodeRaftM1Test {

    private static final long MIN_NANOS = Duration.ofMillis(150).toNanos();
    private static final long MAX_NANOS = Duration.ofMillis(300).toNanos();

    @Test
    void singleNodeElectsItselfAndCommitsNoop() {
        try (SimCluster cluster = SimCluster.singleNode(42)) {
            cluster.start();
            assertThat(cluster.leader()).as("尚未到选举超时").isNull();

            long electedAt = cluster.advanceUntilLeader(Duration.ofSeconds(2));

            assertThat(cluster.leader()).isEqualTo(NodeId.of("n1"));
            RaftNode n1 = cluster.node("n1");
            assertThat(n1.role()).isEqualTo(Role.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(1L);
            assertThat(n1.lastLogIndex()).as("当前term的NO-OP").isEqualTo(1L);
            assertThat(n1.commitIndex()).as("单节点立即提交").isEqualTo(1L);
            assertThat(n1.lastApplied()).isEqualTo(1L);
            assertThat(electedAt).as("选举超时取自 [150ms,300ms)").isBetween(MIN_NANOS, MAX_NANOS);
            cluster.assertInvariants();
        }
    }

    @Test
    void proposedSetIsCommittedAppliedAndVisibleInStateMachine() {
        try (SimCluster cluster = SimCluster.singleNode(7)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));

            CompletableFuture<Long> applied = cluster.propose("n1", setCommand("x", "1"));

            assertThat(applied).isCompletedWithValue(2L); // index 1 = NO-OP, index 2 = SET
            RaftNode n1 = cluster.node("n1");
            assertThat(n1.commitIndex()).isEqualTo(2L);
            assertThat(n1.lastApplied()).isEqualTo(2L);

            InMemoryKvStateMachine sm = (InMemoryKvStateMachine) n1.stateMachine();
            assertThat(sm.get(ByteString.copyFromUtf8("x")).map(ByteString::toStringUtf8)).contains("1");
            cluster.assertInvariants();
        }
    }

    @Test
    void sameSeedReproducesByteIdenticalHistory() {
        History first = run(42);
        History second = run(42);

        assertThat(second).as("相同seed → 逐字节一致history").isEqualTo(first);
        assertThat(first.leaderTimeNanos()).isBetween(MIN_NANOS, MAX_NANOS);
        assertThat(first.xValue()).isEqualTo("1");
    }

    // --- helpers --------------------------------------------------------------

    private record History(String digest, long leaderTimeNanos, String xValue) {}

    private static History run(long seed) {
        try (SimCluster cluster = SimCluster.singleNode(seed)) {
            cluster.start();
            long electedAt = cluster.advanceUntilLeader(Duration.ofSeconds(2));
            cluster.propose("n1", setCommand("x", "1")); // 单节点：drain内同步commit+apply
            RaftNode n1 = cluster.node("n1");
            InMemoryKvStateMachine sm = (InMemoryKvStateMachine) n1.stateMachine();
            String xValue = sm.get(ByteString.copyFromUtf8("x")).map(ByteString::toStringUtf8).orElse(null);
            return new History(n1.stateDigest(), electedAt, xValue);
        }
    }

    private static byte[] setCommand(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }
}
