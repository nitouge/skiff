package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;

import java.util.ArrayList;
import java.util.List;

/**
 * 某列族上的SPI迭代器：在 {@link LsmCompactingIterator}（跨MemTable + 各SSTable的归并 + 去重 + 清理）之上，
 * 过滤出本CF（按storageKey前缀）、剥去前缀，得到该CF的<b>存活</b> (userKey, value)，按userKey升序。
 *
 * <p>当前实现把结果物化为列表再游标遍历（{@code seekToLast} 等需要随机定位、且 {@link StorageRaftLog} 恢复边界依赖它）。
 * 底层归并是真正的k路归并；物化只为支持双向定位，超大CF上可改为惰性双堆。
 */
final class LsmCfIterator implements KeyValueIterator {

    private final List<byte[]> keys = new ArrayList<>();
    private final List<byte[]> values = new ArrayList<>();

    // 游标；-1是统一的“无效/越界”哨兵（空迭代器、越过两端均归为-1）。
    private int idx = -1;

    LsmCfIterator(List<InternalIterator> sources, List<RangeTombstone> tombstones, LsmColumnFamilyHandle cf) {
        LsmCompactingIterator it = new LsmCompactingIterator(sources, tombstones);
        for (; it.valid(); it.next()) {
            byte[] sk = InternalKey.storageKey(it.internalKey());
            if (cf.owns(sk)) {
                keys.add(cf.userKey(sk));
                values.add(it.value());
            }
        }
    }

    @Override
    public void seekToFirst() {
        idx = keys.isEmpty() ? -1 : 0;
    }

    @Override
    public void seekToLast() {
        idx = keys.size() - 1;
    }

    /** 下界（lower-bound）二分：定位到第一个 {@code >= target} 的userKey；无则置无效。 */
    @Override
    public void seek(byte[] target) {
        int lo = 0;
        int hi = keys.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (InternalKey.compareStorageKeys(keys.get(mid), target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        idx = lo < keys.size() ? lo : -1;
    }

    @Override
    public boolean isValid() {
        return idx >= 0 && idx < keys.size();
    }

    @Override
    public void next() {
        if (idx >= 0) {
            idx++;
            if (idx >= keys.size()) {
                idx = -1;
            }
        }
    }

    @Override
    public byte[] key() {
        if (!isValid()) {
            throw new IllegalStateException("iterator not valid");
        }
        return keys.get(idx);
    }

    @Override
    public byte[] value() {
        if (!isValid()) {
            throw new IllegalStateException("iterator not valid");
        }
        return values.get(idx);
    }

    @Override
    public void close() {
        keys.clear();
        values.clear();
        idx = -1;
    }
}
