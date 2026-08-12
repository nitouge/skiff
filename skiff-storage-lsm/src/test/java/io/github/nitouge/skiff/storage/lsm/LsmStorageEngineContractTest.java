package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 自研LSM引擎跑<b>同一套引擎无关契约</b>（与 {@code StorageEngineContractTest}/RocksDB逐条对应）——
 * 配置翻转、Raft代码零改动。断言基于可恢复性与可观察行为，而非文件布局。
 */
class LsmStorageEngineContractTest {

    private static StorageEngine open(Path dir) {
        LsmStorageEngine engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    @Test
    void putGetDeleteAcrossColumnFamilies(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle log = e.columnFamily("raft-log");
            ColumnFamilyHandle meta = e.columnFamily("raft-meta");
            e.put(log, k("a"), v("1"));
            e.put(meta, k("a"), v("2"));
            assertThat(e.get(log, k("a"))).isEqualTo(v("1"));
            assertThat(e.get(meta, k("a"))).isEqualTo(v("2"));
            e.delete(log, k("a"));
            assertThat(e.get(log, k("a"))).isNull();
            assertThat(e.get(meta, k("a"))).isEqualTo(v("2"));
        }
    }

    @Test
    void writeBatchIsAtomicAndDeleteRangeWorks(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            WriteBatch b = e.newWriteBatch();
            b.put(cf, k("k1"), v("1"));
            b.put(cf, k("k2"), v("2"));
            b.put(cf, k("k3"), v("3"));
            assertThat(b.count()).isEqualTo(3);
            e.write(b);
            b.close();
            assertThat(e.get(cf, k("k2"))).isEqualTo(v("2"));

            e.deleteRange(cf, k("k1"), k("k3")); // [k1,k3) → 删k1,k2，留k3
            assertThat(e.get(cf, k("k1"))).isNull();
            assertThat(e.get(cf, k("k2"))).isNull();
            assertThat(e.get(cf, k("k3"))).isEqualTo(v("3"));
        }
    }

    @Test
    void iteratorYieldsKeysInByteOrder(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            ColumnFamilyHandle cf = e.columnFamily("raft-log");
            for (long i : new long[]{3, 1, 2, 10}) {
                e.put(cf, be(i), v("e" + i));
            }
            try (KeyValueIterator it = e.newIterator(cf)) {
                it.seekToFirst();
                List<Long> seen = new ArrayList<>();
                while (it.isValid()) {
                    seen.add(decode(it.key()));
                    it.next();
                }
                assertThat(seen).containsExactly(1L, 2L, 3L, 10L);
                it.seekToLast();
                assertThat(decode(it.key())).isEqualTo(10L);
            }
        }
    }

    @Test
    void dataSurvivesEngineReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            e.put(e.columnFamily("raft-meta"), k("term"), v("7"));
        }
        try (StorageEngine e = open(dir)) { // 重建引擎、同一目录 → WAL回放
            assertThat(e.get(e.columnFamily("raft-meta"), k("term"))).isEqualTo(v("7"));
        }
    }

    @Test
    void factoryIsDiscoverableViaServiceLoader(@TempDir Path dir) {
        StorageEngineFactory lsm =
                ServiceLoader.load(StorageEngineFactory.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(f -> f.name().equals("lsm"))
                        .findFirst()
                        .orElseThrow();
        try (StorageEngine e = lsm.create(StorageOptions.createAt(dir))) {
            e.put(e.columnFamily("kv-data"), k("x"), v("y"));
            assertThat(e.get(e.columnFamily("kv-data"), k("x"))).isEqualTo(v("y"));
        }
    }

    @Test
    void openFailureThrowsStorageExceptionAndLeavesEngineClean(@TempDir Path dir) {
        LsmStorageEngine engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        assertThatThrownBy(() -> engine.open(new StorageOptions(dir.resolve("missing"), false)))
                .isInstanceOf(StorageException.class);
        engine.close(); // 幂等、安全
    }

    private static byte[] k(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] v(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] be(long index) {
        return ByteBuffer.allocate(Long.BYTES).putLong(index).array();
    }

    private static long decode(byte[] key) {
        return ByteBuffer.wrap(key).getLong();
    }
}
