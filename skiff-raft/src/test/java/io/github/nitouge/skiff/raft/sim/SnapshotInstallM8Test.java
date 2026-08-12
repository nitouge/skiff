package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性、多节点）：
 *
 * <ul>
 *   <li>日志压缩：提交足够多命令后leader取快照并截断log前缀（{@code firstLogIndex} 前移），全体状态机仍收敛。
 *   <li>InstallSnapshot追平：被分区到截断点之外的follower——其所需entry已被leader压缩丢弃——在愈合后
 *       <b>只能</b>经InstallSnapshot重新加入并收敛（log从快照之后重新编号）。
 *   <li>全程 {@link SimCluster#assertInvariants()}（含跨节点已提交一致性）成立。
 * </ul>
 */
class SnapshotInstallM8Test {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    private static SimCluster threeNodes(long seed, int threshold) {
        SimCluster cluster = SimCluster.of(seed, RaftTiming.defaults(), "n1", "n2", "n3");
        for (String id : IDS) {
            cluster.node(id).setSnapshotThreshold(threshold); // start()前调低阈值以触发压缩
        }
        return cluster;
    }

    @Test
    void leaderCompactsLogAfterThresholdAndClusterStaysConsistent() {
        try (SimCluster cluster = threeNodes(1L, 3)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();

            for (int i = 0; i < 12; i++) {
                cluster.propose(leader, set("k" + i, "v" + i));
            }
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(leader).firstLogIndex()).as("leader log已压缩（firstLogIndex前移）").isGreaterThan(1L);

            String sm = sm(cluster, "n1");
            for (String id : IDS) {
                assertThat(sm(cluster, id)).as("节点" + id + "状态机收敛").isEqualTo(sm);
            }
            assertThat(sm).contains("k0=v0").contains("k11=v11");
            cluster.assertInvariants();
        }
    }

    @Test
    void followerPartitionedPastTruncationCatchesUpViaInstallSnapshot() {
        try (SimCluster cluster = threeNodes(1L, 3)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            List<String> followers = others(leader);
            String lagging = followers.get(0);
            String connected = followers.get(1);

            // 隔离一个follower；leader + connected仍构成quorum，可提交并压缩。
            cluster.partition(List.of(lagging), List.of(leader, connected));
            for (int i = 0; i < 12; i++) {
                cluster.propose(leader, set("k" + i, "v" + i));
            }
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(leader).firstLogIndex())
                    .as("leader在follower被隔离期间压缩了log——其需要的entry已被丢弃")
                    .isGreaterThan(cluster.node(lagging).lastLogIndex());
            assertThat(sm(cluster, lagging)).as("被隔离follower落后").isNotEqualTo(sm(cluster, leader));

            // 愈合 -> leader无法用AppendEntries（entry已压缩），只能InstallSnapshot让follower追平。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(2));

            assertThat(cluster.node(lagging).firstLogIndex())
                    .as("follower经InstallSnapshot安装快照（log从快照之后重新编号，firstLogIndex > 1）")
                    .isGreaterThan(1L);
            assertThat(sm(cluster, lagging)).as("follower经InstallSnapshot追平leader").isEqualTo(sm(cluster, leader));
            assertThat(cluster.node(lagging).lastApplied()).isEqualTo(cluster.node(leader).lastApplied());
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static String sm(SimCluster cluster, String id) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine()).digest();
    }

    private static List<String> others(String leader) {
        return IDS.stream().filter(id -> !id.equals(leader)).toList();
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
