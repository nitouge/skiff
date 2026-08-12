package io.github.nitouge.skiff.storage.lsm;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 套件在lsm下通过：引擎无关的 {@link StorageRaftLog} 适配器在<b>自研LSM引擎</b>上的持久化与崩溃恢复
 * ——与 {@code StorageRaftLogTest}（RocksDB）逐条对应。证明Raft log适配器是RocksDB→LSM的配置翻转、零改动。
 * 这也重压测了LSM的 {@code deleteRange}（truncate）+ flush + 重开恢复路径。
 */
class StorageRaftLogLsmTest {

    private static StorageEngine open(Path dir) {
        LsmStorageEngine engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    @Test
    void appendsAndRecoversBoundsAfterReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftLog log = new StorageRaftLog(e, new StorageRaftMeta(e));
            assertThat(log.lastLogIndex()).isZero();
            assertThat(log.firstLogIndex()).isEqualTo(1L);
            log.appendEntries(List.of(entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")));
            assertThat(log.firstLogIndex()).isEqualTo(1L);
            assertThat(log.lastLogIndex()).isEqualTo(3L);
            assertThat(log.termAt(2)).isEqualTo(1L);
        }
        try (StorageEngine e = open(dir)) {
            StorageRaftLog log = new StorageRaftLog(e, new StorageRaftMeta(e));
            assertThat(log.firstLogIndex()).isEqualTo(1L);
            assertThat(log.lastLogIndex()).isEqualTo(3L);
            assertThat(log.getEntry(3).getData().toStringUtf8()).isEqualTo("c");
        }
    }

    @Test
    void truncateSuffixRemovesTailAndAllowsReAppend(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftLog log = new StorageRaftLog(e, new StorageRaftMeta(e));
            log.appendEntries(List.of(entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")));
            log.truncateSuffix(1);
            assertThat(log.lastLogIndex()).isEqualTo(1L);
            assertThatThrownBy(() -> log.getEntry(2)).isInstanceOf(IndexOutOfBoundsException.class);
            log.appendEntries(List.of(entry(2, 2, "B")));
            assertThat(log.lastLogIndex()).isEqualTo(2L);
            assertThat(log.termAt(2)).isEqualTo(2L);
            assertThat(log.getEntry(2).getData().toStringUtf8()).isEqualTo("B");
        }
    }

    @Test
    void truncatePrefixToEmptyRecoversRebasedFirstIndexAfterReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftMeta meta = new StorageRaftMeta(e);
            StorageRaftLog log = new StorageRaftLog(e, meta);
            log.appendEntries(List.of(entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")));
            log.truncatePrefix(10);
            assertThat(log.firstLogIndex()).isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L);
        }
        try (StorageEngine e = open(dir)) {
            StorageRaftMeta meta = new StorageRaftMeta(e);
            StorageRaftLog log = new StorageRaftLog(e, meta);
            assertThat(log.firstLogIndex()).as("rebased firstIndex在重开后保留").isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L);
            log.appendEntries(List.of(entry(10, 5, "x")));
            assertThat(log.getEntry(10).getData().toStringUtf8()).isEqualTo("x");
        }
    }

    @Test
    void recoversBoundaryFromSnapshotMetaWhenFirstLogIndexLaggedAtCrash(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            new StorageRaftMeta(e)
                    .setSnapshotMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(9).setLastIncludedTerm(5).build());
        }
        try (StorageEngine e = open(dir)) {
            StorageRaftMeta meta = new StorageRaftMeta(e);
            StorageRaftLog log = new StorageRaftLog(e, meta);
            assertThat(log.firstLogIndex()).isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L);
            assertThat(log.termAt(9)).isEqualTo(5L);
        }
    }

    private static LogEntry entry(long index, long term, String data) {
        return LogEntry.newBuilder()
                .setIndex(index)
                .setTerm(term)
                .setType(EntryType.DATA)
                .setData(ByteString.copyFromUtf8(data))
                .build();
    }
}
