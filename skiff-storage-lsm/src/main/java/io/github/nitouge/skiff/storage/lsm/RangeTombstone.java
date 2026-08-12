package io.github.nitouge.skiff.storage.lsm;

/**
 * 范围墓碑（range tombstone）：把storageKey区间 {@code [begin, end)} 上所有sequence小于 {@code seq} 的键
 * 一次性遮蔽（删除）。支撑SPI的 {@code deleteRange}（Raft的 {@code truncatePrefix}/{@code truncateSuffix}
 * 与状态机restore清空CF都依赖它）。在get/归并时：若某键被一个 {@code seq} 高于其自身版本的范围墓碑覆盖，则视为已删除；
 * 之后更高seq的写入仍然胜出（覆盖墓碑）。
 */
public record RangeTombstone(byte[] begin, byte[] end, long seq) {

    /** storageKey是否落在 {@code [begin, end)} 内。 */
    public boolean covers(byte[] storageKey) {
        return InternalKey.compareStorageKeys(begin, storageKey) <= 0
                && InternalKey.compareStorageKeys(storageKey, end) < 0;
    }
}
