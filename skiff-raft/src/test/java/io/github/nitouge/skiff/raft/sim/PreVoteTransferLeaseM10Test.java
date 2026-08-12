package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性、多节点）：
 *
 * <ul>
 *   <li><b>Pre-Vote</b>：被分区隔离的节点反复选举超时也<b>绝不自增 term</b>（pre-vote拿不到quorum），重连后不扰动健康leader。
 *   <li><b>leadership transfer</b>：{@code transferLeadership} 把领导权移交给已追平的follower，已提交数据不丢失。
 *   <li><b>leader租约快速读</b>（opt-in）：租约内的读无需心跳轮即可服务（即便此刻被分区）；租约过期后回退ReadIndex。
 * </ul>
 */
class PreVoteTransferLeaseM10Test {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    @Test
    void preVotePreventsPartitionedNodeFromDisruptingHealthyLeader() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            long leaderTerm = cluster.node(leader).currentTerm();
            List<String> followers = others(leader);
            String isolated = followers.get(0);

            // 隔离一个follower；leader + 另一follower仍是quorum。
            cluster.partition(List.of(isolated), List.of(leader, followers.get(1)));
            cluster.advance(Duration.ofSeconds(3)); // 被隔离者反复选举超时 → pre-vote失败 → term不自增

            assertThat(cluster.node(isolated).currentTerm())
                    .as("Pre-Vote：被隔离节点term绝不自增（否则重连会扰动leader）")
                    .isEqualTo(leaderTerm);
            assertThat(cluster.node(leader).role()).as("leader未被扰动").isEqualTo(Role.LEADER);
            assertThat(cluster.node(leader).currentTerm()).as("leader term不变").isEqualTo(leaderTerm);

            // 愈合 → 被隔离者作为follower重新加入，leader与term不变（无重选举）。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(1));
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            assertThat(cluster.node(leader).role()).isEqualTo(Role.LEADER);
            assertThat(cluster.node(leader).currentTerm()).isEqualTo(leaderTerm);
            assertThat(cluster.node(isolated).role()).isEqualTo(Role.FOLLOWER);
            cluster.assertInvariants();
        }
    }

    @Test
    void leadershipTransferMovesLeadershipToTargetWithoutLosingData() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String oldLeader = cluster.leader().value();
            cluster.propose(oldLeader, set("k", "v"));
            cluster.advance(Duration.ofMillis(300)); // 复制到follower（目标需追平）
            String target = others(oldLeader).get(0);

            cluster.node(oldLeader).transferLeadership(NodeId.of(target));
            cluster.drain();
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(target).role()).as("目标接任为leader").isEqualTo(Role.LEADER);
            assertThat(cluster.node(oldLeader).role()).as("旧leader退为follower").isEqualTo(Role.FOLLOWER);
            assertThat(cluster.leaderCount()).isEqualTo(1L);

            String sm = sm(cluster, target);
            for (String id : IDS) {
                assertThat(sm(cluster, id)).as("节点 " + id + " 状态机收敛").isEqualTo(sm);
            }
            assertThat(sm).as("已提交数据未丢失").contains("k=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void leadershipTransferAbortsAndResumesProposeWhenTimeoutNowIsLost() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            cluster.propose(leader, set("k", "v"));
            cluster.advance(Duration.ofMillis(300)); // 目标先追平
            List<String> followers = others(leader);
            String target = followers.get(0);

            // 分区目标 → 发给它的TimeoutNow丢失（转移无法完成）。leader + 另一follower仍是quorum。
            cluster.partition(List.of(target), List.of(leader, followers.get(1)));
            cluster.node(leader).transferLeadership(NodeId.of(target));
            cluster.drain();

            // 转移期间propose被拒（停止接受新写）。
            CompletableFuture<Long> blocked = cluster.node(leader).propose(set("a", "1"));
            cluster.drain();
            assertThat(blocked).as("转移期间拒绝propose").isCompletedExceptionally();

            // 超过electionMax后转移放弃，propose恢复（仍是leader）。
            cluster.advance(Duration.ofMillis(400)); // > electionMax(300ms)
            assertThat(cluster.node(leader).role()).as("转移放弃后仍是leader").isEqualTo(Role.LEADER);
            CompletableFuture<Long> resumed = cluster.propose(leader, set("c", "1"));
            cluster.advance(Duration.ofMillis(300));
            assertThat(resumed).as("转移放弃后propose恢复").isCompleted();
            cluster.assertInvariants();
        }
    }

    @Test
    void leaseReadServesWithinLeaseWithoutHeartbeatRound() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            for (String id : IDS) {
                cluster.node(id).setLeaseReads(true); // opt-in
            }
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            cluster.propose(leader, set("k", "v"));
            cluster.advance(Duration.ofMillis(100));

            // 第一次读：慢路径（一轮心跳确认）+ 建立租约。
            CompletableFuture<String> slow = cluster.node(leader).read(() -> value(cluster, leader, "k"));
            cluster.drain();
            cluster.advance(Duration.ofMillis(50));
            cluster.drain();
            assertThat(slow).as("ReadIndex慢路径读到最新值").isCompletedWithValue("v");

            // 把leader从follower分区：它已无法再做心跳轮确认。
            cluster.partition(List.of(leader), others(leader));

            // 租约内的快速读：无需心跳轮即可服务（证明租约快速路径）。
            CompletableFuture<String> leaseRead = cluster.node(leader).read(() -> value(cluster, leader, "k"));
            cluster.drain();
            assertThat(leaseRead).as("租约内快速读：无心跳轮也能服务").isCompletedWithValue("v");

            // 租约过期后（仍分区）：回退ReadIndex，取不到quorum → 读不就绪（绝不返回陈旧值）。
            cluster.advance(Duration.ofMillis(300)); // > leaseSpan(~120ms)
            CompletableFuture<String> expired = cluster.node(leader).read(() -> value(cluster, leader, "k"));
            cluster.drain();
            cluster.advance(Duration.ofMillis(100));
            assertThat(expired).as("租约过期 + 分区 → 回退ReadIndex，读不就绪").isNotCompleted();
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static String sm(SimCluster cluster, String id) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine()).digest();
    }

    private static String value(SimCluster cluster, String id, String key) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine())
                .get(ByteString.copyFromUtf8(key))
                .map(ByteString::toStringUtf8)
                .orElse(null);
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
