package io.github.nitouge.skiff.storage.lsm;

import java.util.List;

/**
 * 在 {@link MergingInternalIterator} 之上做<b>去重 + 清理</b>：对每个storageKey只保留seq最高的版本，并丢弃
 * <b>死键</b>（点墓碑DELETION，或被seq更高的范围墓碑覆盖者）。产出“当前可见的最新值”流。
 *
 * <p>读路径（CF迭代器）与compaction共用它：
 * <ul>
 *   <li>读：包一层CF过滤 + 剥前缀即得该CF的存活 (userKey,value)。
 *   <li>compaction：因为是把<b>全部</b>层归并（其下再无更旧数据），死键可被物理丢弃、范围墓碑可不再保留——直接把它
 *       喂给 {@link SsTableWriter}（范围墓碑传空）即得一张只含最新存活值的紧凑SSTable。
 * </ul>
 */
final class LsmCompactingIterator implements InternalIterator {

    private final MergingInternalIterator merge;
    private final List<RangeTombstone> tombstones;
    private byte[] lastSeenStorageKey;
    private byte[] curIk;
    private byte[] curVal;

    LsmCompactingIterator(List<InternalIterator> sources, List<RangeTombstone> tombstones) {
        this.merge = new MergingInternalIterator(sources);
        this.tombstones = tombstones;
        advance();
    }

    private void advance() {
        while (merge.valid()) {
            byte[] ik = merge.internalKey();
            byte[] val = merge.value();
            merge.next();
            byte[] sk = InternalKey.storageKey(ik);
            // 归并按seq降序产出，故同一storageKey首次出现的即最新版本；其余皆为较旧版本，跳过。
            if (lastSeenStorageKey != null && InternalKey.compareStorageKeys(sk, lastSeenStorageKey) == 0) {
                continue;
            }
            lastSeenStorageKey = sk;
            // 死键：被seq严格更高的范围墓碑覆盖（同seq的写入仍胜出），或本身就是点删除墓碑。
            if (maxTombstoneSeq(sk) > InternalKey.sequence(ik) || InternalKey.type(ik) == InternalKey.DELETION) {
                continue;
            }
            curIk = ik;
            curVal = val;
            return;
        }
        curIk = null;
        curVal = null;
    }

    private long maxTombstoneSeq(byte[] storageKey) {
        long max = -1;
        for (RangeTombstone t : tombstones) {
            if (t.seq() > max && t.covers(storageKey)) {
                max = t.seq();
            }
        }
        return max;
    }

    @Override
    public boolean valid() {
        return curIk != null;
    }

    @Override
    public byte[] internalKey() {
        return curIk;
    }

    @Override
    public byte[] value() {
        return curVal;
    }

    @Override
    public void next() {
        advance();
    }
}
