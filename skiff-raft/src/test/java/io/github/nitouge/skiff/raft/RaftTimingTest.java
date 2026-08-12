package io.github.nitouge.skiff.raft;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * RaftTiming校验：心跳间隔必须显著小于选举超时下限,否则一次心跳丢失就足以触发
 * 无谓重选,集群会在稳态下频繁抖动。约束见 {@link RaftTiming} 注释。
 */
class RaftTimingTest {

    @Test
    void defaults_areValid() {
        RaftTiming t = RaftTiming.defaults();
        // 默认值 50ms / 150~300ms：满足 heartbeat ≤ electionMin/3
        assertThat(t.heartbeatNanos()).isEqualTo(50_000_000L);
        assertThat(t.electionMinNanos()).isEqualTo(150_000_000L);
        assertThat(t.electionMaxNanos()).isEqualTo(300_000_000L);
    }

    @Test
    void heartbeatAtElectionMinDividedBy3_isAccepted() {
        // 边界:heartbeat 刚好等于 electionMin/3 → 接受
        RaftTiming.ofMillis(150, 300, 50); // 50 == 150/3
    }

    @Test
    void heartbeatAboveElectionMinDividedBy3_isRejected() {
        // 心跳 60ms,electionMin 150ms → 60 > 50 → 违反,启动应直接 fail-fast
        assertThatThrownBy(() -> RaftTiming.ofMillis(150, 300, 60))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("heartbeatNanos")
                .hasMessageContaining("electionMinNanos/3");
    }

    @Test
    void maxBelowMin_isRejected() {
        assertThatThrownBy(() -> RaftTiming.ofMillis(300, 150, 50))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("electionMaxNanos < electionMinNanos");
    }

    @Test
    void nonPositiveValues_areRejected() {
        assertThatThrownBy(() -> RaftTiming.ofMillis(0, 300, 50))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("electionMinNanos");
        assertThatThrownBy(() -> RaftTiming.ofMillis(150, 300, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("heartbeatNanos");
    }

    @Test
    void ofMillis_preservesNanosConversion() {
        RaftTiming t = RaftTiming.ofMillis(150, 300, 50);
        assertThat(t.electionMinNanos()).isEqualTo(150_000_000L);
        assertThat(t.electionMaxNanos()).isEqualTo(300_000_000L);
        assertThat(t.heartbeatNanos()).isEqualTo(50_000_000L);
    }
}
