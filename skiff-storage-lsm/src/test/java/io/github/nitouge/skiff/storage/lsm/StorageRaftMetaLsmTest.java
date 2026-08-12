package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link StorageRaftMeta}（term/vote原子持久化、防double-vote的基础）在自研LSM引擎上的行为，
 * 与 {@code StorageRaftMetaTest}（RocksDB）逐条对应。
 */
class StorageRaftMetaLsmTest {

    private static StorageEngine open(Path dir) {
        LsmStorageEngine engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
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
            meta.setTermAndVote(6, null);
            assertThat(meta.currentTerm()).isEqualTo(6L);
            assertThat(meta.votedFor()).isNull();
        }
        try (StorageEngine e = open(dir)) {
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
