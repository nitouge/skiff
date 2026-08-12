package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** LSM专项：flush落SSTable、多次flush触发compaction、跨flush+compaction的墓碑不复活、范围删除正确。 */
class LsmFlushCompactionTest {

    private static LsmStorageEngine open(Path dir) {
        LsmStorageEngine e = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        e.open(StorageOptions.createAt(dir));
        return e;
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static long sstCount(Path dir) throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(p -> p.getFileName().toString().endsWith(".sst")).count();
        }
    }

    @Test
    void flushPersistsToSstableAndSurvivesReopen(@TempDir Path dir) throws IOException {
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            e.put(cf, b("a"), b("1"));
            e.put(cf, b("b"), b("2"));
            e.flush(true);
            assertThat(sstCount(dir)).as("flush产生一张SSTable").isEqualTo(1);
            assertThat(e.get(cf, b("a"))).isEqualTo(b("1")); // 从SSTable读
            assertThat(e.get(cf, b("b"))).isEqualTo(b("2"));
        }
        try (LsmStorageEngine e = open(dir)) { // 重开：从MANIFEST + SSTable加载（WAL已在flush时重置）
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            assertThat(e.get(cf, b("a"))).isEqualTo(b("1"));
            assertThat(e.get(cf, b("b"))).isEqualTo(b("2"));
        }
    }

    @Test
    void manyFlushesTriggerCompactionAndAllDataReadable(@TempDir Path dir) throws IOException {
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            for (int i = 0; i < 6; i++) {
                e.put(cf, b("k" + i), b("v" + i));
                e.flush(true); // 每次flush一张SSTable；超过阈值(4)触发全量compaction
            }
            assertThat(sstCount(dir)).as("compaction把SSTable数压回有界").isLessThanOrEqualTo(4);
            for (int i = 0; i < 6; i++) {
                assertThat(e.get(cf, b("k" + i))).as("k" + i + " 经compaction后仍可读").isEqualTo(b("v" + i));
            }
        }
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            for (int i = 0; i < 6; i++) {
                assertThat(e.get(cf, b("k" + i))).isEqualTo(b("v" + i));
            }
        }
    }

    @Test
    void deletedKeyDoesNotResurrectAfterCompaction(@TempDir Path dir) {
        // 经典tombstone复活：旧SSTable有 k=v，新SSTable有k的墓碑；全量compaction后k必须消失、绝不复活。
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            e.put(cf, b("k"), b("v"));
            e.flush(true); // sst1: k=v
            e.delete(cf, b("k"));
            e.flush(true); // sst2: k墓碑
            for (int i = 0; i < 4; i++) { // 再flush几张触发compaction（>4张）
                e.put(cf, b("filler" + i), b("x"));
                e.flush(true);
            }
            assertThat(e.get(cf, b("k"))).as("墓碑覆盖旧值，compaction后不复活").isNull();
            for (int i = 0; i < 4; i++) {
                assertThat(e.get(cf, b("filler" + i))).isEqualTo(b("x"));
            }
        }
        try (LsmStorageEngine e = open(dir)) {
            assertThat(e.get(e.columnFamily("kv-data"), b("k"))).isNull();
        }
    }

    @Test
    void rangeDeleteCorrectAcrossFlushAndCompaction(@TempDir Path dir) {
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("raft-log");
            e.put(cf, b("k1"), b("1"));
            e.put(cf, b("k2"), b("2"));
            e.put(cf, b("k3"), b("3"));
            e.flush(true); // sst1: k1,k2,k3
            e.deleteRange(cf, b("k1"), b("k3")); // 删k1,k2（留k3）
            e.flush(true); // sst2: 范围墓碑
            e.put(cf, b("k2"), b("new2")); // 更高seq → 覆盖范围墓碑
            for (int i = 0; i < 4; i++) { // 触发compaction
                e.put(cf, b("z" + i), b("x"));
                e.flush(true);
            }
            assertThat(e.get(cf, b("k1"))).as("k1被范围删除").isNull();
            assertThat(e.get(cf, b("k2"))).as("k2被更高seq重写后存活").isEqualTo(b("new2"));
            assertThat(e.get(cf, b("k3"))).as("k3在范围外").isEqualTo(b("3"));
        }
    }

    @Test
    void readsMergeMemtableOverSstable(@TempDir Path dir) {
        try (LsmStorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            e.put(cf, b("k"), b("old"));
            e.flush(true); // k=old在SSTable
            e.put(cf, b("k"), b("new")); // k=new在MemTable（更高seq）
            assertThat(e.get(cf, b("k"))).as("MemTable版本（更新）胜出").isEqualTo(b("new"));
            try (var it = e.newIterator(cf)) {
                it.seekToFirst();
                assertThat(it.value()).isEqualTo(b("new")); // 归并迭代器也取最新
            }
        }
    }
}
