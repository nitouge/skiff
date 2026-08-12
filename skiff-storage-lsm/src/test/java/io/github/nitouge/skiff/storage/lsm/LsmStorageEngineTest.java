package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** LSM专项语义：多版本最新胜出、范围墓碑被更高seq写入覆盖、WAL回放跨重开恢复（含范围删除）。 */
class LsmStorageEngineTest {

    private static StorageEngine open(Path dir) {
        LsmStorageEngine e = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        e.open(StorageOptions.createAt(dir));
        return e;
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void latestVersionWins(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            e.put(cf, b("k"), b("v1"));
            e.put(cf, b("k"), b("v2"));
            e.put(cf, b("k"), b("v3"));
            assertThat(e.get(cf, b("k"))).isEqualTo(b("v3"));
        }
    }

    @Test
    void rangeTombstoneThenHigherSeqPutSurvives(@TempDir Path dir) {
        // 模拟Raft truncate-then-reappend：deleteRange删除区间，随后对区间内key的新写（更高seq）应胜出。
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("raft-log");
            e.put(cf, b("k1"), b("old1"));
            e.put(cf, b("k2"), b("old2"));
            e.deleteRange(cf, b("k1"), b("k3")); // 删k1,k2
            assertThat(e.get(cf, b("k1"))).isNull();
            assertThat(e.get(cf, b("k2"))).isNull();
            e.put(cf, b("k2"), b("new2")); // 更高seq → 覆盖范围墓碑
            assertThat(e.get(cf, b("k2"))).isEqualTo(b("new2"));
            assertThat(e.get(cf, b("k1"))).isNull(); // k1仍被删
        }
    }

    @Test
    void deleteRangeAndPutsSurviveReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            e.put(cf, b("a"), b("1"));
            e.put(cf, b("b"), b("2"));
            e.put(cf, b("c"), b("3"));
            e.deleteRange(cf, b("a"), b("c")); // 删a,b（留c）
            e.put(cf, b("a"), b("11")); // 重新写a
        }
        try (StorageEngine e = open(dir)) { // WAL回放重建（含范围墓碑 + 其后的写）
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            assertThat(e.get(cf, b("a"))).isEqualTo(b("11"));
            assertThat(e.get(cf, b("b"))).isNull();
            assertThat(e.get(cf, b("c"))).isEqualTo(b("3"));
        }
    }

    @Test
    void deletedKeyStaysDeletedAcrossReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("raft-meta");
            e.put(cf, b("vote"), b("n1"));
            e.delete(cf, b("vote"));
        }
        try (StorageEngine e = open(dir)) {
            assertThat(e.get(e.columnFamily("raft-meta"), b("vote"))).isNull();
        }
    }
}
