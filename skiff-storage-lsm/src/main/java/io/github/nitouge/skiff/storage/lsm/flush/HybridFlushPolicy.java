package io.github.nitouge.skiff.storage.lsm.flush;

import io.github.nitouge.skiff.storage.lsm.MemTableView;

/**
 * 组合多个子策略：任一子策略返回true即触发flush（短路求值）。
 *
 * <p>典型用例：{@code new HybridFlushPolicy(new SizeFlushPolicy(4MB), new TimeFlushPolicy(2min, ...))}——
 * MemTable满4MB或距上次flush超过2分钟即刷写。
 *
 * <p>注意：短路求值下，size触发会"屏蔽"time子策略的状态更新（{@code TimeFlushPolicy#lastFlushAt}），
 * 但size触发本身意味着memtable被刷空，time子策略下次调用又因memtable为空直接返回false，
 * 不会过早触发。{@code LsmStorageEngine.flushMemTable()} 的空检查是最后一道防线。
 */
public final class HybridFlushPolicy implements FlushPolicy {

    private final FlushPolicy[] policies;

    public HybridFlushPolicy(FlushPolicy... policies) {
        if (policies == null || policies.length == 0) {
            throw new IllegalArgumentException("policies must be non-empty");
        }
        this.policies = policies;
    }

    @Override
    public boolean shouldFlush(MemTableView mem) {
        for (FlushPolicy p : policies) {
            if (p.shouldFlush(mem)) {
                return true;
            }
        }
        return false;
    }
}
