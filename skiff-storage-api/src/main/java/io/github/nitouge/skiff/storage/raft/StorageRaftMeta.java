package io.github.nitouge.skiff.storage.raft;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.WriteBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * 与引擎无关的 {@link RaftMetaStorage}，构建在 {@link StorageEngine} SPI之上。
 *
 * <p>{@link #setTermAndVote} 把term与vote写进<b>同一个已sync的WriteBatch</b>——绝不拆开，否则
 * 会重新引入double-vote的安全性bug。{@code votedFor} 为 {@code null} 表示本term未投票（以删除该key
 * 表示）。{@code lastApplied} 不在此存储：它完全由状态机拥有（与用户数据同batch写入、重启时由状态机恢复）。
 */
public final class StorageRaftMeta implements RaftMetaStorage {

    private static final Logger log = LoggerFactory.getLogger(StorageRaftMeta.class);

    private static final String CF = "raft-meta";
    private static final byte[] KEY_TERM = utf8("term");
    private static final byte[] KEY_VOTE = utf8("vote");
    private static final byte[] KEY_SNAPSHOT = utf8("snapshot");
    private static final byte[] KEY_FIRST_LOG_INDEX = utf8("firstLogIndex");

    private final StorageEngine engine;
    private final ColumnFamilyHandle cf;

    public StorageRaftMeta(StorageEngine engine) {
        this.engine = engine;
        this.cf = engine.columnFamily(CF);
        log.info("StorageRaftMeta opened: term={} firstLogIndex={} snapIdx={}",
                currentTerm(), firstLogIndex(), snapshotMeta().getLastIncludedIndex());
    }

    @Override
    public long currentTerm() {
        return getLong(KEY_TERM, 0);
    }

    @Override
    public String votedFor() {
        byte[] v = engine.get(cf, KEY_VOTE);
        return v == null ? null : new String(v, StandardCharsets.UTF_8);
    }

    @Override
    public void setTermAndVote(long term, String votedFor) {
        try (WriteBatch batch = engine.newWriteBatch()) {
            batch.put(cf, KEY_TERM, encodeLong(term));
            if (votedFor == null) {
                batch.delete(cf, KEY_VOTE);
            } else {
                batch.put(cf, KEY_VOTE, votedFor.getBytes(StandardCharsets.UTF_8));
            }
            engine.write(batch); // 一个原子的、已sync的batch
            log.debug("StorageRaftMeta setTermAndVote term={} votedFor={}", term, votedFor);
        }
    }

    @Override
    public SnapshotMeta snapshotMeta() {
        byte[] v = engine.get(cf, KEY_SNAPSHOT);
        if (v == null) {
            return SnapshotMeta.getDefaultInstance();
        }
        try {
            return SnapshotMeta.parseFrom(v);
        } catch (InvalidProtocolBufferException e) {
            throw new StorageException("corrupt snapshot meta", e);
        }
    }

    @Override
    public void setSnapshotMeta(SnapshotMeta meta) {
        engine.put(cf, KEY_SNAPSHOT, meta.toByteArray());
        log.info("StorageRaftMeta setSnapshotMeta idx={} term={}",
                meta.getLastIncludedIndex(), meta.getLastIncludedTerm());
    }

    @Override
    public long firstLogIndex() {
        // Raft日志 1-indexed：未发生过日志截断（compaction）时首条index为1。
        return getLong(KEY_FIRST_LOG_INDEX, 1);
    }

    @Override
    public void setFirstLogIndex(long index) {
        engine.put(cf, KEY_FIRST_LOG_INDEX, encodeLong(index));
    }

    // key缺失（全新节点）时返回defaultValue，而非0/抛错。
    private long getLong(byte[] key, long defaultValue) {
        byte[] v = engine.get(cf, key);
        return v == null ? defaultValue : ByteBuffer.wrap(v).getLong();
    }

    private static byte[] encodeLong(long value) {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
