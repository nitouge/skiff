package io.github.nitouge.skiff.common.time;

/**
 * 由 {@link System#nanoTime()} 支撑的生产环境 {@link Clock} 实现。
 *
 * <p>无状态，故以单例 {@link #INSTANCE} 共享，可被任意线程安全调用；测试中用 {@code SimulatedClock}
 * 替换以获得确定性计时。
 */
public final class SystemClock implements Clock {

    public static final SystemClock INSTANCE = new SystemClock();

    @Override
    public long nowNanos() {
        return System.nanoTime();
    }
}
