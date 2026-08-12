package io.github.nitouge.skiff.storage.rocksdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link StorageRaftMeta}：term/vote原子持久化，重开后恢复（防double-vote的基础）。 */
class StorageRaftMetaTest {

    private static StorageEngine open(Path dir) {
        RocksDbStorageEngine engine = new RocksDbStorageEngine();
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    @Test
    void termAndVotePersistAndRecover(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftMeta meta = new StorageRaftMeta(e);
            assertThat(meta.currentTerm()).isZero();
            assertThat(meta.votedFor()).isNull();

            meta.setTermAndVote(5, "n2");
            assertThat(meta.currentTerm()).isEqualTo(5L);
            assertThat(meta.votedFor()).isEqualTo("n2");

            meta.setTermAndVote(6, null); // 新term，清空投票
            assertThat(meta.currentTerm()).isEqualTo(6L);
            assertThat(meta.votedFor()).isNull();
        }
        try (StorageEngine e = open(dir)) { // 重建：恢复
            StorageRaftMeta meta = new StorageRaftMeta(e);
            assertThat(meta.currentTerm()).isEqualTo(6L);
            assertThat(meta.votedFor()).isNull();
        }
    }

    @Test
    void firstLogIndexPersists(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            StorageRaftMeta meta = new StorageRaftMeta(e);
            assertThat(meta.firstLogIndex()).isEqualTo(1L);
            meta.setFirstLogIndex(42);
            assertThat(meta.firstLogIndex()).isEqualTo(42L);
        }
        try (StorageEngine e = open(dir)) {
            assertThat(new StorageRaftMeta(e).firstLogIndex()).isEqualTo(42L);
        }
    }
}
