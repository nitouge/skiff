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
 * joint consensus（C_{old,new}）的<b>原子多服务器</b>成员变更——一步同时增/删多个投票者，经联合
 * 配置过渡（任何quorum须同时是Cold与Cnew的多数派 → 不会出现不相交多数派各自当选/提交）。验证：变更原子完成、
 * 最终投票者集正确、全程恰好一个leader、已提交数据不丢、不变量成立（含leader被换出时干净退位、Cnew选出新leader）。
 */
class JointConsensusM17Test {

    @Test
    void atomicallySwapsTwoServersViaJointConsensus() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            for (int i = 0; i < 3; i++) {
                cluster.propose(leader, set("k" + i, "v"));
            }
            cluster.advance(Duration.ofMillis(300));

            // 原子地把{n1,n2,n3}换成{n3,n4,n5}（删n1,n2 + 加n4,n5，一步完成）。
            cluster.addNode("n4");
            cluster.addNode("n5");
            CompletableFuture<Void> change =
                    cluster.node(leader)
                            .changeMembership(List.of(NodeId.of("n3"), NodeId.of("n4"), NodeId.of("n5")));
            driveUntil(cluster, change);
            assertThat(change).as("原子多服务器变更完成").isCompleted();
            cluster.advance(Duration.ofSeconds(2)); // 若leader被换出而退位，给Cnew选出新leader的时间

            NodeId now = cluster.leader();
            assertThat(now).as("Cnew中有leader").isNotNull();
            assertThat(cluster.node(now.value()).currentVoters())
                    .as("最终投票者集 = Cnew")
                    .containsExactlyInAnyOrder(NodeId.of("n3"), NodeId.of("n4"), NodeId.of("n5"));
            assertThat(cluster.leaderCount()).as("恰好一个leader").isEqualTo(1L);

            // Cnew投票者状态机收敛、基线数据存活。
            String ref = sm(cluster, now.value());
            for (String id : List.of("n3", "n4", "n5")) {
                assertThat(sm(cluster, id)).as(id + " 收敛").isEqualTo(ref);
            }
            assertThat(ref).as("已提交数据未丢失").contains("k0=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void jointChangeRemovingLeaderStepsDownAndCnewElectsNewLeader() {
        try (SimCluster cluster = SimCluster.of(4L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String oldLeader = cluster.leader().value();
            cluster.propose(oldLeader, set("k", "v"));
            cluster.advance(Duration.ofMillis(300));

            // 把leader换出：Cnew = 两个原follower + 一个新节点（不含oldLeader）。
            List<String> followers = List.of("n1", "n2", "n3").stream().filter(id -> !id.equals(oldLeader)).toList();
            cluster.addNode("n6");
            CompletableFuture<Void> change =
                    cluster.node(oldLeader)
                            .changeMembership(
                                    List.of(NodeId.of(followers.get(0)), NodeId.of(followers.get(1)), NodeId.of("n6")));
            driveUntil(cluster, change);
            assertThat(change).as("移除leader的原子变更完成").isCompleted();
            cluster.advance(Duration.ofSeconds(2)); // 旧leader退位后，给Cnew选出新leader的时间

            assertThat(cluster.node(oldLeader).role()).as("被换出的旧leader退位").isEqualTo(Role.FOLLOWER);
            NodeId newLeader = cluster.leader();
            assertThat(newLeader).isNotNull();
            assertThat(newLeader.value()).isNotEqualTo(oldLeader);
            assertThat(cluster.node(newLeader.value()).currentVoters())
                    .doesNotContain(NodeId.of(oldLeader))
                    .containsExactlyInAnyOrder(
                            NodeId.of(followers.get(0)), NodeId.of(followers.get(1)), NodeId.of("n6"));
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            assertThat(sm(cluster, newLeader.value())).as("数据存活").contains("k=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void rejectsChangeOnNonLeaderAndEmptyTarget() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            String follower = List.of("n1", "n2", "n3").stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();

            CompletableFuture<Void> onFollower =
                    cluster.node(follower).changeMembership(List.of(NodeId.of("n1"), NodeId.of("n2")));
            cluster.drain();
            assertThat(onFollower).as("非leader拒绝").isCompletedExceptionally();

            CompletableFuture<Void> empty = cluster.node(leader).changeMembership(List.of());
            cluster.drain();
            assertThat(empty).as("空目标集拒绝").isCompletedExceptionally();
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static void driveUntil(SimCluster cluster, CompletableFuture<?> target) {
        for (int i = 0; i < 120 && !target.isDone(); i++) {
            cluster.advance(Duration.ofMillis(50)); // 心跳驱动新节点追赶 + 联合/最终配置提交
        }
    }

    private static String sm(SimCluster cluster, String id) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine()).digest();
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
