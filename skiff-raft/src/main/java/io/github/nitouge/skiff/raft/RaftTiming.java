package io.github.nitouge.skiff.raft;

import java.time.Duration;

/**
 * Raft计时参数（纳秒）。选举超时在 {@code [electionMinNanos, electionMaxNanos)} 内随机取值（带seed的Random），
 * 以打散选票瓜分；心跳间隔应远小于选举超时下限。
 */
public record RaftTiming(long electionMinNanos, long electionMaxNanos, long heartbeatNanos) {

    /**
     * 心跳必须显著小于选举超时下限——否则一次心跳丢失就足以让follower误判leader失联并发
     * 起选举,集群会在稳态下频繁抖动甚至选不出leader。比例阈值取heartbeat ≤ electionMin/3
     * (给至少3次心跳机会)。这是Raft文档的常见建议,本类以编译期校验强制约束以免误配。
     */
    private static final long HEARTBEAT_MIN_HEARTBEATS_PER_ELECTION = 3;

    public RaftTiming {
        if (electionMinNanos <= 0) {
            throw new IllegalArgumentException("electionMinNanos must be > 0");
        }
        if (electionMaxNanos < electionMinNanos) {
            throw new IllegalArgumentException("electionMaxNanos < electionMinNanos");
        }
        if (heartbeatNanos <= 0) {
            throw new IllegalArgumentException("heartbeatNanos must be > 0");
        }
        long minAllowedHeartbeat = electionMinNanos / HEARTBEAT_MIN_HEARTBEATS_PER_ELECTION;
        if (heartbeatNanos > minAllowedHeartbeat) {
            throw new IllegalArgumentException(
                    "heartbeatNanos " + heartbeatNanos
                            + "ns must be <= electionMinNanos/3 (" + minAllowedHeartbeat
                            + "ns) to avoid spurious elections");
        }
    }

    public static RaftTiming defaults() {
        return new RaftTiming(
                Duration.ofMillis(150).toNanos(),
                Duration.ofMillis(300).toNanos(),
                Duration.ofMillis(50).toNanos());
    }

    /** 毫秒级工厂(供配置加载):输入越界仍由构造器抛IllegalArgumentException。 */
    public static RaftTiming ofMillis(long electionMinMillis, long electionMaxMillis, long heartbeatMillis) {
        return new RaftTiming(
                Duration.ofMillis(electionMinMillis).toNanos(),
                Duration.ofMillis(electionMaxMillis).toNanos(),
                Duration.ofMillis(heartbeatMillis).toNanos());
    }
}
