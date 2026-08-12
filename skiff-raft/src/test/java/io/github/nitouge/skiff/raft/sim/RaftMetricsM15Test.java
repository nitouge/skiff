package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.nitouge.skiff.common.metrics.SimpleMetrics;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import org.junit.jupiter.api.Test;

/**
 * 验收：共识指标（term/commit/applied/role gauge、选举/当选/propose/apply计数、apply计时器）被记录；
 * RaftStateDumper（{@code stateReport}）给出可读快照。用进程内 {@link SimpleMetrics} 在确定性sim下断言。
 */
class RaftMetricsM15Test {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    @Test
    void recordsConsensusMetricsAndStateReport() {
        Map<String, SimpleMetrics> ms = new LinkedHashMap<>();
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            for (String id : IDS) {
                SimpleMetrics sm = new SimpleMetrics();
                ms.put(id, sm);
                cluster.node(id).setMetrics(sm); // 在start前注入
            }
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            for (int i = 0; i < 5; i++) {
                cluster.propose(leader, set("k" + i, "v"));
            }
            cluster.advance(Duration.ofMillis(300));

            SimpleMetrics lm = ms.get(leader);
            assertThat(lm.counterValue("raft.election.started")).as("发起过选举").isGreaterThanOrEqualTo(1);
            assertThat(lm.counterValue("raft.leader.elected")).as("当选leader").isGreaterThanOrEqualTo(1);
            assertThat(lm.counterValue("raft.propose.total")).as("5次propose").isEqualTo(5);
            assertThat(lm.counterValue("raft.apply.total")).as("NOOP + 5 SET已apply").isGreaterThanOrEqualTo(6);
            assertThat(lm.timerCount("raft.apply.latency")).as("apply计时器有样本").isGreaterThanOrEqualTo(6);

            assertThat(lm.gaugeValue("raft.is.leader")).as("leader gauge=1").isEqualTo(1);
            assertThat(lm.gaugeValue("raft.term")).isGreaterThanOrEqualTo(1);
            assertThat(lm.gaugeValue("raft.commit.index")).as("commit gauge含NOOP + 5").isGreaterThanOrEqualTo(6);
            assertThat(lm.gaugeValue("raft.role")).isEqualTo(2); // LEADER序号

            // RaftStateDumper：可读快照
            assertThat(cluster.node(leader).stateReport())
                    .contains("node=" + leader)
                    .contains("role=LEADER");

            // follower的leader gauge=0
            for (String f : IDS) {
                if (!f.equals(leader)) {
                    assertThat(ms.get(f).gaugeValue("raft.is.leader")).as(f + " 非leader").isZero();
                }
            }
        }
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
