package io.github.nitouge.skiff.storage.lsm;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * 跳表（skiplist）MemTable——LSM的可写内存层。键为 {@link InternalKey} 编码的内部键（storageKey + seq + type）、
 * 按 {@link InternalKey#COMPARATOR} 有序（storageKey升序、同键内seq降序）；外加一组范围墓碑 {@link RangeTombstone}。
 *
 * <p>用 {@link ConcurrentSkipListMap} 作为跳表实现。单线程使用（RaftNode调度线程/测试driver），无需并发；用它纯
 * 粹因为它<b>是</b>一个有序跳表（符合LSM心智模型）且自带 {@code ceilingEntry} 便于按seq定位最新版本。
 */
final class MemTable implements MemTableView {

    private final ConcurrentSkipListMap<byte[], byte[]> entries = new ConcurrentSkipListMap<>(InternalKey.COMPARATOR);
    private final List<RangeTombstone> rangeTombstones = new ArrayList<>();
    private long approxBytes;

    void put(byte[] storageKey, long seq, byte[] value) {
        add(storageKey, seq, InternalKey.VALUE, value);
    }

    void delete(byte[] storageKey, long seq) {
        add(storageKey, seq, InternalKey.DELETION, new byte[0]);
    }

    void deleteRange(byte[] beginStorageKey, byte[] endStorageKey, long seq) {
        rangeTombstones.add(new RangeTombstone(beginStorageKey.clone(), endStorageKey.clone(), seq));
        approxBytes += beginStorageKey.length + endStorageKey.length + 16;
    }

    private void add(byte[] storageKey, long seq, byte type, byte[] value) {
        entries.put(InternalKey.encode(storageKey, seq, type), value);
        approxBytes += storageKey.length + value.length + 24;
    }

    /**
     * 仅查本MemTable内 {@code storageKey} 在 {@code snapshotSeq}（含）之前的最新<b>点</b>版本（不折叠范围墓碑——
     * 范围墓碑由引擎跨层用 {@link #maxRangeTombstoneSeq} 统一比较）。{@code deleted} 表示该点版本是DELETION墓碑。
     */
    Lookup pointGet(byte[] storageKey, long snapshotSeq) {
        // seekTarget用type=0xFF，按internal-key序恰好落在该键seq ≤ snapshotSeq的最新版本上（seq降序）。
        Map.Entry<byte[], byte[]> e = entries.ceilingEntry(InternalKey.seekTarget(storageKey, snapshotSeq));
        if (e != null) {
            byte[] ik = e.getKey();
            // ceilingEntry可能越过该键、落到下一个storageKey上，故需再校验storageKey相等。
            if (InternalKey.compareStorageKeys(InternalKey.storageKey(ik), storageKey) == 0) {
                return new Lookup(true, InternalKey.type(ik) == InternalKey.DELETION, e.getValue(), InternalKey.sequence(ik));
            }
        }
        return Lookup.ABSENT;
    }

    /** 覆盖 {@code storageKey} 且seq ≤ {@code snapshotSeq} 的范围墓碑中最大的seq；无则-1。 */
    long maxRangeTombstoneSeq(byte[] storageKey, long snapshotSeq) {
        long max = -1;
        for (RangeTombstone t : rangeTombstones) {
            if (t.seq() <= snapshotSeq && t.seq() > max && t.covers(storageKey)) {
                max = t.seq();
            }
        }
        return max;
    }

    @Override
    public long approximateBytes() {
        return approxBytes;
    }

    @Override
    public boolean isEmpty() {
        return entries.isEmpty() && rangeTombstones.isEmpty();
    }

    List<RangeTombstone> rangeTombstones() {
        return rangeTombstones;
    }

    /** 全部内部键条目（已按internal-key序），供flush写SSTable/调试。 */
    ConcurrentSkipListMap<byte[], byte[]> entries() {
        return entries;
    }

    /** 按internal-key序产出全部点版本（含各历史版本与墓碑），供归并/flush。 */
    InternalIterator internalIterator() {
        return new InternalIterator() {
            private final Iterator<Map.Entry<byte[], byte[]>> it = entries.entrySet().iterator();
            private Map.Entry<byte[], byte[]> cur = it.hasNext() ? it.next() : null;

            @Override
            public boolean valid() {
                return cur != null;
            }

            @Override
            public byte[] internalKey() {
                return cur.getKey();
            }

            @Override
            public byte[] value() {
                return cur.getValue();
            }

            @Override
            public void next() {
                cur = it.hasNext() ? it.next() : null;
            }
        };
    }
}
