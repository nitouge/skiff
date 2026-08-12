package io.github.nitouge.skiff.storage.rocksdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link StorageRaftLog} 基于RocksDB的持久化与崩溃恢复（重开引擎对象，边界与内容恢复）。 */
class StorageRaftLogTest {

    private static StorageEngine open(Path dir) {
        RocksDbStorageEngine engine = new RocksDbStorageEngine();
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    @Test
    void appendsAndRecoversBoundsAfterReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftLog log = new StorageRaftLog(e, new StorageRaftMeta(e));
            assertThat(log.lastLogIndex()).isZero();
            assertThat(log.firstLogIndex()).isEqualTo(1L); // 空log: first == last+1
            log.appendEntries(List.of(entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")));
            assertThat(log.firstLogIndex()).isEqualTo(1L);
            assertThat(log.lastLogIndex()).isEqualTo(3L);
            assertThat(log.termAt(2)).isEqualTo(1L);
        }
        try (StorageEngine e = open(dir)) { // 重建：从磁盘恢复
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

            // 在更高term重新追加index 2（truncate-and-append）。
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

            log.truncatePrefix(10); // 压缩掉全部 → 逻辑firstIndex跳到10，物理log为空
            assertThat(log.firstLogIndex()).isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L); // 空：first == last+1
        }
        try (StorageEngine e = open(dir)) { // 重开：物理为空，firstIndex须从持久化meta恢复
            StorageRaftMeta meta = new StorageRaftMeta(e);
            StorageRaftLog log = new StorageRaftLog(e, meta);
            assertThat(log.firstLogIndex()).as("rebased firstIndex 在重开后保留").isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L);

            log.appendEntries(List.of(entry(10, 5, "x"))); // 续接append从index 10开始
            assertThat(log.getEntry(10).getData().toStringUtf8()).isEqualTo("x");
        }
    }

    @Test
    void recoversBoundaryFromSnapshotMetaWhenFirstLogIndexLaggedAtCrash(@TempDir Path dir) {
        // 模拟truncatePrefix压缩到空、在deleteRange之后、setFirstLogIndex之前崩溃：
        // snapshotMeta已落盘（边界index=9），但firstLogIndex仍是旧值（默认1），log物理为空。
        try (StorageEngine e = open(dir)) {
            new StorageRaftMeta(e)
                    .setSnapshotMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(9).setLastIncludedTerm(5).build());
            // 不写任何log entry、不setFirstLogIndex（停留在默认1）。
        }
        try (StorageEngine e = open(dir)) { // 重开：recoverBounds须用snapshot边界纠正滞后的firstLogIndex
            StorageRaftMeta meta = new StorageRaftMeta(e);
            StorageRaftLog log = new StorageRaftLog(e, meta);
            assertThat(log.firstLogIndex())
                    .as("空log时firstIndex取max(持久化值, snapshot边界+1)，防从旧index重新编号覆盖已提交entry")
                    .isEqualTo(10L);
            assertThat(log.lastLogIndex()).isEqualTo(9L);
            assertThat(log.termAt(9)).as("边界term仍可由snapshotMeta服务").isEqualTo(5L);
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
