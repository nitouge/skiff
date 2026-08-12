package io.github.nitouge.skiff.storage.lsm.flush;

import io.github.nitouge.skiff.storage.lsm.MemTableView;

/**
 * 基于MemTable字节大小的flush触发策略。
 *
 * <p>当 {@link MemTableView#approximateBytes()} 达到或超过阈值时触发flush。
 */
public final class SizeFlushPolicy implements FlushPolicy {

    private final long thresholdBytes;

    public SizeFlushPolicy(long thresholdBytes) {
        if (thresholdBytes <= 0) {
            throw new IllegalArgumentException("thresholdBytes must be > 0");
        }
        this.thresholdBytes = thresholdBytes;
    }

    public long thresholdBytes() {
        return thresholdBytes;
    }

    @Override
    public boolean shouldFlush(MemTableView mem) {
        return mem.approximateBytes() >= thresholdBytes;
    }
}
