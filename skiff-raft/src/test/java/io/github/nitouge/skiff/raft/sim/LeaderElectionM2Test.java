package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性、多节点）：
 *
 * <ul>
 *   <li>选举活性：3节点在有界sim时间内选出<b>恰好一个</b> leader，并在持续心跳下保持稳定。
 *   <li>少数派无法选举成功：被隔离的单节点拿不到quorum，永不成为leader。
 *   <li>陈旧leader退位：被隔离进少数派的旧leader，在分区愈合后看到更高term即退位。
 * </ul>
 */
class LeaderElectionM2Test {

    private static SimCluster threeNodes(long seed) {
        return SimCluster.of(seed, RaftTiming.defaults(), "n1", "n2", "n3");
    }

    @Test
    void electsExactlyOneStableLeader() {
        try (SimCluster cluster = threeNodes(1L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));

            NodeId leader = cluster.leader();
            assertThat(leader).isNotNull();
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            cluster.assertInvariants();

            // 心跳应让该leader在后续时间内保持稳定（follower不超时改选）。
            cluster.advance(Duration.ofSeconds(1));
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            assertThat(cluster.leader()).isEqualTo(leader);
            cluster.assertInvariants();
        }
    }

    @Test
    void minorityPartitionCannotElect() {
        try (SimCluster cluster = threeNodes(2L)) {
            cluster.start();
            cluster.partition(List.of("n3"), List.of("n1", "n2")); // 隔离n3（少数派）

            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            cluster.advance(Duration.ofSeconds(1));

            // 多数派{n1,n2} 选出leader；被隔离的n3拿不到quorum，永不当选。
            assertThat(cluster.leader()).isIn(NodeId.of("n1"), NodeId.of("n2"));
            assertThat(cluster.node("n3").role()).isNotEqualTo(Role.LEADER);
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            cluster.assertInvariants();
        }
    }

    @Test
    void staleLeaderStepsDownAfterPartitionHeals() {
        try (SimCluster cluster = threeNodes(3L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));

            NodeId oldLeader = cluster.leader();
            long oldTerm = cluster.node(oldLeader.value()).currentTerm();

            // 把旧leader隔离进少数派；多数派会在更高term选出新leader。
            List<String> majority = Stream.of("n1", "n2", "n3").filter(id -> !id.equals(oldLeader.value())).toList();
            cluster.partition(List.of(oldLeader.value()), majority);
            cluster.advance(Duration.ofSeconds(2));

            NodeId newLeader = cluster.leader(); // leader()取term最高者 → 新leader
            assertThat(newLeader).isNotEqualTo(oldLeader);
            assertThat(cluster.node(newLeader.value()).currentTerm()).isGreaterThan(oldTerm);
            assertThat(cluster.node(oldLeader.value()).role())
                    .as("被隔离的旧leader仍自认为leader")
                    .isEqualTo(Role.LEADER);

            // 愈合：旧leader看到更高term → 退位为follower。
            cluster.heal();
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.node(oldLeader.value()).role()).isEqualTo(Role.FOLLOWER);
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            cluster.assertInvariants();
        }
    }
}
