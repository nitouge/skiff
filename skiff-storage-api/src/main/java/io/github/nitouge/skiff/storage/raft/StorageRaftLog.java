package io.github.nitouge.skiff.storage.raft;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.WriteBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * 与引擎无关（engine-agnostic）的 {@link RaftLogStorage}，构建在 {@link StorageEngine} SPI之上，因此
 * RocksDB与自研LSM共用同一份适配器，切换只是配置变更。
 *
 * <p>log的key是8字节<b>大端（big-endian）</b> index，使字典序 == 数值序（{@code seekToLast} 即取最大
 * index；连续 {@code deleteRange} 才能正确截断）。{@code firstIndex}/{@code lastIndex} 在构造时由迭代器从
 * 持久化log中恢复（崩溃恢复的基础）。空log时 {@code firstLogIndex == lastLogIndex + 1}。
 */
public final class StorageRaftLog implements RaftLogStorage {

    private static final Logger log = LoggerFactory.getLogger(StorageRaftLog.class);

    private static final String CF = "raft-log";

    private final StorageEngine engine;
    private final RaftMetaStorage meta;
    private final ColumnFamilyHandle cf;
    private long firstIndex;
    private long lastIndex; // 空log时为firstIndex-1

    public StorageRaftLog(StorageEngine engine, RaftMetaStorage meta) {
        this.engine = engine;
        this.meta = meta;
        this.cf = engine.columnFamily(CF);
        recoverBounds();
        log.info("StorageRaftLog opened: log=[{}..{}] snapshot={}", firstIndex, lastIndex, meta.snapshotMeta().getLastIncludedIndex());
    }

    private void recoverBounds() {
        try (KeyValueIterator it = engine.newIterator(cf)) {
            it.seekToLast();
            if (it.isValid()) {
                lastIndex = decode(it.key());
                it.seekToFirst();
                firstIndex = decode(it.key());
            } else {
                // 物理为空：可能是truncatePrefix/reset 压缩后的状态。firstIndex取“持久化逻辑值”与“snapshot
                // 边界+1”的较大者——防truncatePrefix在deleteRange与setFirstLogIndex两次同步写之间崩溃，
                // 导致firstLogIndex滞后（否则恢复后会从旧index重新编号，覆盖其它副本已提交的entry）。
                long bySnapshot = meta.snapshotMeta().getLastIncludedIndex() + 1;
                firstIndex = Math.max(meta.firstLogIndex(), bySnapshot);
                lastIndex = firstIndex - 1;
            }
        }
    }

    @Override
    public long firstLogIndex() {
        return firstIndex;
    }

    @Override
    public long lastLogIndex() {
        return lastIndex;
    }

    @Override
    public long termAt(long index) {
        if (index == 0) {
            return 0;
        }
        if (index < firstIndex) {
            // 压缩边界：firstIndex之前的entry已被truncatePrefix/install丢弃，其term只可能是
            // snapshot的last_included_term（leader复制时prevLogIndex恰落在该边界处）。
            SnapshotMeta snap = meta.snapshotMeta();
            if (index == snap.getLastIncludedIndex()) {
                return snap.getLastIncludedTerm();
            }
            throw new IndexOutOfBoundsException("termAt(" + index + ") below snapshot boundary firstIndex=" + firstIndex);
        }
        return getEntry(index).getTerm();
    }

    @Override
    public LogEntry getEntry(long index) {
        if (index < firstIndex || index > lastIndex) {
            throw new IndexOutOfBoundsException("getEntry(" + index + ") out of [" + firstIndex + ".." + lastIndex + "]");
        }
        byte[] bytes = engine.get(cf, encode(index));
        if (bytes == null) {
            throw new StorageException("missing log entry at index " + index);
        }
        try {
            return LogEntry.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new StorageException("corrupt log entry at index " + index, e);
        }
    }

    @Override
    public void appendEntries(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return;
        }
        WriteBatch batch = engine.newWriteBatch();
        try {
            long expect = lastIndex + 1;
            for (LogEntry e : entries) {
                if (e.getIndex() != expect) {
                    throw new IllegalArgumentException("non-contiguous append: expected " + expect + " got " + e.getIndex());
                }
                batch.put(cf, encode(e.getIndex()), e.toByteArray());
                expect++;
            }
            engine.write(batch); // 一个已sync的WriteBatch（ack前持久化）
            lastIndex = expect - 1;
            if (log.isDebugEnabled()) {
                log.debug("StorageRaftLog append count={} range=[{}..{}]", entries.size(), entries.get(0).getIndex(), lastIndex);
            }
        } finally {
            batch.close();
        }
    }

    @Override
    public void truncateSuffix(long lastIndexKept) {
        if (lastIndexKept >= lastIndex) {
            return;
        }
        long from = Math.max(lastIndexKept + 1, firstIndex);
        engine.deleteRange(cf, encode(from), encode(lastIndex + 1)); // synced；重新追加前已落盘
        long prev = lastIndex;
        // lastIndexKept可能落在firstIndex之前（要保留的尾部已被prefix压缩丢光），
        // 此时退化为空log，lastIndex不能跌破firstIndex-1。
        lastIndex = Math.max(lastIndexKept, firstIndex - 1);
        log.info("StorageRaftLog truncateSuffix {} -> {} (was {})", lastIndexKept, lastIndex, prev);
    }

    @Override
    public void truncatePrefix(long firstIndexKept) {
        if (firstIndexKept <= firstIndex) {
            return;
        }
        long upTo = Math.min(firstIndexKept, lastIndex + 1);
        engine.deleteRange(cf, encode(firstIndex), encode(upTo));
        firstIndex = firstIndexKept;
        if (lastIndex < firstIndex - 1) {
            // 压缩点越过了原有末尾（log整体被丢弃），同步维持空log的firstIndex==lastIndex+1不变量。
            lastIndex = firstIndex - 1;
        }
        meta.setFirstLogIndex(firstIndex); // 持久化逻辑firstIndex（log压缩后物理可能为空）
        log.info("StorageRaftLog truncatePrefix kept={} (log=[{}..{}])", firstIndexKept, firstIndex, lastIndex);
    }

    @Override
    public void reset(long nextLogIndex) {
        if (lastIndex >= firstIndex) {
            engine.deleteRange(cf, encode(firstIndex), encode(lastIndex + 1));
        }
        firstIndex = nextLogIndex;
        lastIndex = nextLogIndex - 1;
        meta.setFirstLogIndex(firstIndex); // 持久化逻辑firstIndex（InstallSnapshot后log为空）
        log.info("StorageRaftLog reset nextIdx={} (log empty)", nextLogIndex);
    }

    static byte[] encode(long index) {
        return ByteBuffer.allocate(Long.BYTES).putLong(index).array(); // big-endian
    }

    static long decode(byte[] key) {
        return ByteBuffer.wrap(key).getLong();
    }
}
