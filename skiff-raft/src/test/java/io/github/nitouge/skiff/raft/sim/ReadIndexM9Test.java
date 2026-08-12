package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性、多节点）：ReadIndex线性一致读。
 *
 * <ul>
 *   <li>健康leader的读反映已提交的写（读得到最新值）。
 *   <li><b>关键安全性</b>：被分区隔离的<b>旧leader</b>（仍自认leader）发起的ReadIndex读<b>绝不返回陈旧值</b>
 *       ——它无法用一轮心跳取得quorum ack，故读不就绪；愈合退位后该读以 {@code NotLeaderException} 失败。
 *       同时多数派的新leader读到最新值。
 * </ul>
 */
class ReadIndexM9Test {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    private static SimCluster threeNodes(long seed) {
        return SimCluster.of(seed, RaftTiming.defaults(), "n1", "n2", "n3");
    }

    @Test
    void readIndexReflectsCommittedWrites() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();

            cluster.propose(leader, set("k", "v1"));
            cluster.advance(Duration.ofSeconds(1));
            assertThat(readNow(cluster, leader, "k")).isCompletedWithValue("v1");

            cluster.propose(leader, set("k", "v2"));
            cluster.advance(Duration.ofSeconds(1));
            assertThat(readNow(cluster, leader, "k")).as("ReadIndex读到最新已提交值").isCompletedWithValue("v2");

            cluster.assertInvariants();
        }
    }

    @Test
    void partitionedOldLeaderReadIndexNeverServesStale() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String oldLeader = cluster.leader().value();
            cluster.propose(oldLeader, set("x", "1"));
            cluster.advance(Duration.ofMillis(500));

            // 隔离旧leader；多数派选出更高term的新leader并提交x=2。
            List<String> majority = others(oldLeader);
            cluster.partition(List.of(oldLeader), majority);
            cluster.advance(Duration.ofSeconds(3));
            String newLeader = cluster.leader().value(); // term最高者 = 新leader
            assertThat(newLeader).isNotEqualTo(oldLeader);
            cluster.propose(newLeader, set("x", "2"));
            cluster.advance(Duration.ofMillis(500));

            // 旧leader（被隔离、仍自认leader）的ReadIndex读：无法确认leadership → 不就绪，绝不返回陈旧x=1。
            CompletableFuture<String> staleRead = cluster.node(oldLeader).read(() -> value(cluster, oldLeader, "x"));
            cluster.drain();
            cluster.advance(Duration.ofSeconds(1));
            assertThat(staleRead).as("被隔离旧 leader 的读不就绪（绝不返回陈旧值）").isNotCompleted();

            // 新leader的读返回最新x=2。
            assertThat(readNow(cluster, newLeader, "x")).as("新leader读到最新值").isCompletedWithValue("2");

            // 愈合 → 旧leader收到更高term心跳退位 → 其挂起的读以NotLeaderException失败（不永久挂起）。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(2));
            assertThat(staleRead).as("旧leader退位后挂起的读失败").isCompletedExceptionally();
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    /** 发起一次ReadIndex读并把就绪任务跑空 + 推进一轮心跳确认；返回（应已完成的）future。 */
    private static CompletableFuture<String> readNow(SimCluster cluster, String id, String key) {
        CompletableFuture<String> f = cluster.node(id).read(() -> value(cluster, id, key));
        cluster.drain();
        cluster.advance(Duration.ofMillis(200));
        cluster.drain();
        return f;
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
