package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.raft.RaftLogStorage;
import io.github.nitouge.skiff.storage.raft.RaftMetaStorage;

import java.util.ArrayList;
import java.util.List;

/**
 * 进程内、易失（volatile）的 {@link RaftLogStorage} 实现——Raft log后端（在引入RocksDB持久化之前）。
 * 它不做fsync，因此“写前先持久化”的不变量只有 {@code RocksDbRaftLog} 才能真正满足。
 *
 * <p>不变量：entry连续；空log时 {@code firstLogIndex == lastLogIndex + 1}；index从1开始
 * （index 0表示“无entry”，其term为0）。
 */
public final class InMemoryRaftLog implements RaftLogStorage { // public: 供sim测试直接构造

    /** {@code entries.get(0)} 的index；为支持truncatePrefix/reset而保留。 */
    private long firstIndex = 1;
    private final List<LogEntry> entries = new ArrayList<>();
    private final RaftMetaStorage meta; // 供termAt在压缩边界处取snapshot的last_included_term

    public InMemoryRaftLog(RaftMetaStorage meta) {
        this.meta = meta;
    }

    @Override
    public long firstLogIndex() {
        return firstIndex;
    }

    @Override
    public long lastLogIndex() {
        return firstIndex + entries.size() - 1;
    }

    @Override
    public long termAt(long index) {
        if (index == 0) {
            return 0;
        }
        if (index < firstIndex) {
            // 压缩边界：firstIndex之前的entry已被丢弃，其term只可能是snapshot的last_included_term。
            SnapshotMeta snap = meta.snapshotMeta();
            if (index == snap.getLastIncludedIndex()) {
                return snap.getLastIncludedTerm();
            }
            throw new IndexOutOfBoundsException("termAt(" + index + ") below snapshot boundary firstIndex=" + firstIndex);
        }
        if (index > lastLogIndex()) {
            throw new IndexOutOfBoundsException("termAt(" + index + ") out of [" + firstIndex + ".." + lastLogIndex() + "]");
        }
        return entries.get((int) (index - firstIndex)).getTerm();
    }

    @Override
    public LogEntry getEntry(long index) {
        if (index < firstIndex || index > lastLogIndex()) {
            throw new IndexOutOfBoundsException("getEntry(" + index + ") out of [" + firstIndex + ".." + lastLogIndex() + "]");
        }
        return entries.get((int) (index - firstIndex));
    }

    @Override
    public void appendEntries(List<LogEntry> toAppend) {
        for (LogEntry e : toAppend) {
            long expected = lastLogIndex() + 1;
            if (e.getIndex() != expected) {
                throw new IllegalArgumentException("non-contiguous append: expected index " + expected + " got " + e.getIndex());
            }
            entries.add(e);
        }
    }

    @Override
    public void truncateSuffix(long lastIndexKept) {
        if (lastIndexKept >= lastLogIndex()) {
            return;
        }
        // clamp到firstIndex：lastIndexKept可能落在已压缩区间内，此时只删现存entry。
        long removeFrom = Math.max(lastIndexKept + 1, firstIndex);
        for (long i = lastLogIndex(); i >= removeFrom; i--) {
            entries.remove(entries.size() - 1);
        }
    }

    @Override
    public void truncatePrefix(long firstIndexKept) {
        if (firstIndexKept <= firstIndex) {
            return;
        }
        // clamp到lastLogIndex()+1：允许丢弃整段（含尾后位置），避免删除超过现存entry数。
        long drop = Math.min(firstIndexKept, lastLogIndex() + 1) - firstIndex;
        for (long i = 0; i < drop; i++) {
            entries.remove(0);
        }
        firstIndex = firstIndexKept;
    }

    @Override
    public void reset(long nextLogIndex) {
        entries.clear();
        firstIndex = nextLogIndex;
    }
}
