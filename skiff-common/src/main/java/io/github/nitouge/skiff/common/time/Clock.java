package io.github.nitouge.skiff.common.time;

/**
 * 单调（monotonic）时间源，单位为纳秒。
 *
 * <p>在所有读取时间的地方都通过注入方式使用，以便测试可以替换为 {@code SimulatedClock}，从而让
 * Raft的计时具备确定性且可按种子（seed）复现。其取值仅在彼此相对
 * 比较时才有意义，与 {@link System#nanoTime()} 完全一致。
 */
public interface Clock {

    long nowNanos();
}
