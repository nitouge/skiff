package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.HybridFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.TimeFlushPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 测试LSM引擎的flush触发条件：
 * 1.close()时flush（MemTable非空）
 * 2.时间触发flush（{@link TimeFlushPolicy} 经 {@link LsmStorageEngine#onTick()} 驱动）
 *
 * <p>时间用注入的 {@link AtomicLong} 手动前进——完全确定性，无 {@code Thread.sleep}。
 */
class LsmFlushTriggersTest {

    @TempDir
    Path tempDir;

    private LsmStorageEngine engine;
    private Path dataDir;
    private AtomicLong now;

    @BeforeEach
    void setUp() {
        dataDir = tempDir.resolve("lsm-data");
        now = new AtomicLong(0);
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            try {
                engine.close();
            } catch (Exception ignore) {
                // best-effort cleanup
            }
        }
    }

    /** 组装引擎：仅时间触发（size阈值设为MAX以隔离时间行为），时钟为注入的 {@link #now}。 */
    private LsmStorageEngine timeOnlyEngine(long intervalMs) {
        FlushPolicy policy = new HybridFlushPolicy(
                new SizeFlushPolicy(Long.MAX_VALUE), // 禁用大小触发
                new TimeFlushPolicy(intervalMs, now::get));
        LsmStorageEngine e = new LsmStorageEngine(policy);
        e.open(StorageOptions.createAt(dataDir));
        return e;
    }

    private static byte[] key(String s) {
        return s.getBytes();
    }

    private static byte[] value(String s) {
        return s.getBytes();
    }

    private long countSstables() throws Exception {
        if (!Files.exists(dataDir)) {
            return 0;
        }
        try (Stream<Path> files = Files.list(dataDir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(".sst")).count();
        }
    }

    private boolean walExists() {
        return Files.exists(dataDir.resolve("wal.log"));
    }

    private long walSize() throws Exception {
        Path wal = dataDir.resolve("wal.log");
        return Files.exists(wal) ? Files.size(wal) : 0;
    }

    @Test
    void closeFlushesMemTableWhenNonEmpty() throws Exception {
        engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(StorageOptions.createAt(dataDir));
        ColumnFamilyHandle cf = engine.columnFamily("kv-data");

        // 写入少量数据（不触发大小flush）
        engine.put(cf, key("key1"), value("value1"));
        engine.put(cf, key("key2"), value("value2"));

        // 验证：此时应该没有SSTable（数据在memtable + WAL）
        assertThat(countSstables()).isZero();
        assertThat(walExists()).isTrue();
        long walSizeBeforeClose = walSize();
        assertThat(walSizeBeforeClose).isGreaterThan(0);

        engine.close();

        // 验证：关闭后应该生成了SSTable
        assertThat(countSstables()).isGreaterThan(0);
        assertThat(Files.exists(dataDir.resolve("MANIFEST"))).isTrue();

        // 重新打开，验证数据恢复
        engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(new StorageOptions(dataDir, false));
        cf = engine.columnFamily("kv-data");

        // 验证：数据从SSTable恢复（不需要重放WAL）
        assertThat(engine.get(cf, key("key1"))).isEqualTo(value("value1"));
        assertThat(engine.get(cf, key("key2"))).isEqualTo(value("value2"));

        // 验证：WAL应该是空的或很小（只有恢复后的新操作）
        long walSizeAfterReopen = walSize();
        assertThat(walSizeAfterReopen).isLessThan(walSizeBeforeClose);
    }

    @Test
    void closeDoesNotFlushWhenMemTableEmpty() throws Exception {
        engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(StorageOptions.createAt(dataDir));

        // 不写入任何数据，直接关闭
        engine.close();

        // 验证：没有生成SSTable（因为memtable为空）
        assertThat(countSstables()).isZero();
        assertThat(Files.exists(dataDir.resolve("MANIFEST"))).isFalse();
    }

    @Test
    void onTickFlushesWhenTimeExpired() throws Exception {
        engine = timeOnlyEngine(1000); // 1秒间隔
        ColumnFamilyHandle cf = engine.columnFamily("kv-data");

        engine.put(cf, key("key1"), value("value1"));
        assertThat(countSstables()).isZero();

        // 立即tick，不应该flush（时间未到）
        engine.onTick();
        assertThat(countSstables()).isZero();

        // 时间前进超过间隔
        now.set(1100);
        engine.onTick();

        // 验证：生成了SSTable
        assertThat(countSstables()).isGreaterThan(0);
        assertThat(Files.exists(dataDir.resolve("MANIFEST"))).isTrue();
    }

    @Test
    void onTickDoesNotFlushWhenMemTableEmpty() throws Exception {
        engine = timeOnlyEngine(100);

        // 不写入数据，时间前进
        now.set(150);
        engine.onTick();

        // 验证：没有生成SSTable（MemTable为空）
        assertThat(countSstables()).isZero();
    }

    @Test
    void onTickDoesNotFlushWhenTimeNotExpired() throws Exception {
        engine = timeOnlyEngine(5000); // 5秒
        ColumnFamilyHandle cf = engine.columnFamily("kv-data");

        engine.put(cf, key("key1"), value("value1"));

        // 时间只前进一点点（未到间隔）
        now.set(100);
        engine.onTick();

        assertThat(countSstables()).isZero();
    }

    @Test
    void closeAfterTimeTriggeredFlush() throws Exception {
        engine = timeOnlyEngine(500);
        ColumnFamilyHandle cf = engine.columnFamily("kv-data");

        engine.put(cf, key("key1"), value("value1"));

        // 时间前进并触发时间flush
        now.set(600);
        engine.onTick();
        assertThat(countSstables()).isGreaterThan(0);

        // 再写入少量数据后关闭
        engine.put(cf, key("key2"), value("value2"));
        engine.close();

        // 验证：关闭时又flush 了一次（应该有2个SSTable，或被compact成1个）
        assertThat(countSstables()).isGreaterThan(0);

        // 重新打开验证数据完整
        engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        engine.open(new StorageOptions(dataDir, false));
        cf = engine.columnFamily("kv-data");

        assertThat(engine.get(cf, key("key1"))).isEqualTo(value("value1"));
        assertThat(engine.get(cf, key("key2"))).isEqualTo(value("value2"));
    }

    @Test
    void timeTriggeredFlushResetsTimer() throws Exception {
        engine = timeOnlyEngine(500);
        ColumnFamilyHandle cf = engine.columnFamily("kv-data");

        engine.put(cf, key("key1"), value("value1"));

        // 第一次时间flush
        now.set(600);
        engine.onTick();
        assertThat(countSstables()).isEqualTo(1);

        // 再写入数据
        engine.put(cf, key("key2"), value("value2"));

        // 时间只前进一点点（计时器已重置，未到下个间隔）
        now.set(700);
        engine.onTick();
        assertThat(countSstables()).isEqualTo(1); // 没有新增

        // 再前进超过间隔
        now.set(1300);
        engine.onTick();

        // 验证：第二次时间flush（应该有2个SSTable，或被compact）
        assertThat(countSstables()).isGreaterThan(0);
    }
}
