package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.RaftTiming;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性、多节点）：
 *
 * <ul>
 *   <li>命令完成复制：经leader提交的多条命令在所有节点上log + 状态机逐字节收敛。
 *   <li>落后follower修复：被分区落后的follower在愈合后通过AppendEntries追平。
 *   <li>分叉修复：被隔离旧leader的<b>未提交</b>分叉entry，在它退位后被新leader的日志覆盖；已提交entry永不丢失，跨节点保持一致（State Machine Safety）。
 * </ul>
 */
class LogReplicationM3Test {

    private static SimCluster threeNodes(long seed) {
        return SimCluster.of(seed, RaftTiming.defaults(), "n1", "n2", "n3");
    }

    @Test
    void commandsReplicateAndConverge() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();

            CompletableFuture<Long> a = cluster.propose(leader, set("a", "1"));
            CompletableFuture<Long> b = cluster.propose(leader, set("b", "2"));
            CompletableFuture<Long> c = cluster.propose(leader, set("c", "3"));
            cluster.advance(Duration.ofSeconds(1));

            assertThat(a).isCompleted();
            assertThat(b).isCompleted();
            assertThat(c).isCompleted();

            String log = cluster.node("n1").logDigest();
            assertThat(cluster.node("n2").logDigest()).isEqualTo(log);
            assertThat(cluster.node("n3").logDigest()).isEqualTo(log);

            String sm = sm(cluster, "n1");
            assertThat(sm(cluster, "n2")).isEqualTo(sm);
            assertThat(sm(cluster, "n3")).isEqualTo(sm);
            assertThat(sm).contains("a=1").contains("b=2").contains("c=3");
            cluster.assertInvariants();
        }
    }

    @Test
    void laggingFollowerCatchesUpAfterPartitionHeals() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            List<String> followers = others(leader);
            String lagging = followers.get(0);
            String connected = followers.get(1);

            // 隔离一个follower；leader + connected仍构成quorum，可提交。
            cluster.partition(List.of(lagging), List.of(leader, connected));
            cluster.propose(leader, set("a", "1"));
            cluster.propose(leader, set("b", "2"));
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(lagging).logDigest())
                    .as("被隔离的follower落后")
                    .isNotEqualTo(cluster.node(leader).logDigest());

            // 愈合 -> 落后follower经AppendEntries追平。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(lagging).logDigest()).isEqualTo(cluster.node(leader).logDigest());
            assertThat(sm(cluster, lagging)).isEqualTo(sm(cluster, leader));
            cluster.assertInvariants();
        }
    }

    @Test
    void divergentUncommittedEntriesAreOverwritten() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String l1 = cluster.leader().value();

            // 先提交一条命令（全体复制）。
            cluster.propose(l1, set("committed", "1"));
            cluster.advance(Duration.ofMillis(200));
            long committedIndex = cluster.node(l1).commitIndex();

            // 隔离旧leader l1：它继续append分叉entry，但无法提交。
            cluster.partition(List.of(l1), others(l1));
            CompletableFuture<Long> divA = cluster.node(l1).propose(set("divergent", "A"));
            CompletableFuture<Long> divB = cluster.node(l1).propose(set("divergent", "B"));
            cluster.drain();
            assertThat(cluster.node(l1).commitIndex()).as("隔离的leader无法提交").isEqualTo(committedIndex);
            assertThat(cluster.node(l1).lastLogIndex()).isGreaterThan(committedIndex);

            // 多数派在更高term选出新leader l2并提交不同命令。
            cluster.advance(Duration.ofSeconds(2));
            String l2 = cluster.leader().value();
            assertThat(l2).isNotEqualTo(l1);
            cluster.propose(l2, set("winner", "X"));
            cluster.advance(Duration.ofMillis(500));

            // 愈合 -> l1退位、其未提交分叉entry被l2的日志覆盖。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(1));

            String log = cluster.node(l2).logDigest();
            for (String id : List.of("n1", "n2", "n3")) {
                assertThat(cluster.node(id).logDigest()).as("节点 " + id + " 日志收敛").isEqualTo(log);
            }
            String sm = sm(cluster, l2);
            for (String id : List.of("n1", "n2", "n3")) {
                assertThat(sm(cluster, id)).isEqualTo(sm);
            }
            assertThat(sm).contains("committed=1").contains("winner=X");
            assertThat(sm).as("分叉的未提交写入被覆盖，不可见").doesNotContain("divergent");

            // l1退位后，其分叉propose的future以异常失败（不永久挂起）。
            assertThat(divA).isCompletedExceptionally();
            assertThat(divB).isCompletedExceptionally();
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static String sm(SimCluster cluster, String id) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine()).digest();
    }

    private static List<String> others(String leader) {
        return Stream.of("n1", "n2", "n3").filter(id -> !id.equals(leader)).toList();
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
