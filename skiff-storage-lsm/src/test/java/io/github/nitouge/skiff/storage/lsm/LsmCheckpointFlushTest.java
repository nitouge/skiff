package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.HybridFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.TimeFlushPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link LsmStorageEngine#checkpoint} 在写入未达大小阈值（不触发自动size flush）时，
 * <b>主动</b>刷写MemTable到SSTable，让checkpoint体积不含WAL、避免WAL写入与复制冲突。
 */
class LsmCheckpointFlushTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static LsmStorageEngine open(Path dir) {
        // 4MB阈值 + 24h时间阈值——本次测试要size/time都不触发，让checkpoint flush成为唯一刷写路径
        LsmStorageEngine e = new LsmStorageEngine(
                new HybridFlushPolicy(
                        new SizeFlushPolicy(4L * 1024 * 1024),
                        new TimeFlushPolicy(24L * 60 * 60 * 1000, () -> 0L)));
        e.open(StorageOptions.createAt(dir));
        return e;
    }

    private static long fileCount(Path dir, String suffix) throws IOException {
        if (!Files.exists(dir)) {
            return 0;
        }
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(p -> p.getFileName().toString().endsWith(suffix)).count();
        }
    }

    @Test
    void checkpointFlushesMemTableBeforeCopy(@TempDir Path srcDir, @TempDir Path checkpointDir) throws IOException {
        try (LsmStorageEngine e = open(srcDir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");

            // 写入少量数据（远低于4MB 阈值，time policy永不到期）
            for (int i = 0; i < 10; i++) {
                e.put(cf, b("k" + i), b("value-" + i + "-padded-to-have-some-bytes"));
            }

            // 验证：写入未触发flush——源目录没有SSTable但有WAL
            assertThat(fileCount(srcDir, ".sst")).as("checkpoint前无自动flush").isZero();
            assertThat(Files.exists(srcDir.resolve("wal.log"))).isTrue();
            assertThat(Files.exists(srcDir.resolve("MANIFEST"))).as("WAL-only时不应有MANIFEST").isFalse();

            long walSizeBeforeCheckpoint = Files.size(srcDir.resolve("wal.log"));
            assertThat(walSizeBeforeCheckpoint).isGreaterThan(0);

            // 执行checkpoint
            e.checkpoint(checkpointDir);

            // 验证：checkpoint后源目录已有SSTable + MANIFEST（checkpoint触发了一次flush）
            assertThat(fileCount(srcDir, ".sst")).as("checkpoint触发MemTable → SSTable").isEqualTo(1);
            assertThat(Files.exists(srcDir.resolve("MANIFEST"))).isTrue();

            // 验证：checkpoint目录包含MANIFEST + SSTable；WAL已被flushMemTable重置
            // （重置意味着源目录WAL被截断；checkpoint仍复制了那个已被重置的WAL——体积极小/为0）
            assertThat(Files.exists(checkpointDir.resolve("MANIFEST"))).isTrue();
            assertThat(fileCount(checkpointDir, ".sst")).isEqualTo(1);

            Path walInCheckpoint = checkpointDir.resolve("wal.log");
            long walInCheckpointSize = Files.exists(walInCheckpoint) ? Files.size(walInCheckpoint) : 0;
            assertThat(walInCheckpointSize)
                    .as("checkpoint中的WAL应是flushMemTable重置后的极小尺寸，而非整段写入WAL (%d字节)", walSizeBeforeCheckpoint)
                    .isLessThan(walSizeBeforeCheckpoint);
        }
    }

    @Test
    void checkpointDirectoryIsRecoverableAfterFlush(@TempDir Path srcDir, @TempDir Path checkpointDir) throws IOException {
        // 验证checkpoint目录可独立恢复（功能正确性 + checkpoint flush不破坏可恢复性）
        try (LsmStorageEngine e = open(srcDir)) {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            for (int i = 0; i < 5; i++) {
                e.put(cf, b("k" + i), b("v" + i));
            }
            e.checkpoint(checkpointDir);
        }

        // 从checkpoint目录独立打开引擎——必须读到全部5条数据（证明checkpoint完整）
        try (LsmStorageEngine e2 = open(checkpointDir)) {
            ColumnFamilyHandle cf = e2.columnFamily("kv-data");
            for (int i = 0; i < 5; i++) {
                assertThat(e2.get(cf, b("k" + i))).as("checkpoint目录恢复数据k" + i).isEqualTo(b("v" + i));
            }
        }
    }

    @Test
    void checkpointOnEmptyMemTableSkipsFlush(@TempDir Path srcDir, @TempDir Path checkpointDir) throws IOException {
        // 空MemTable时checkpoint应跳过flush：源目录保持原状，checkpoint目录只复制"已存在"的文件。
        // 空库会因Wal构造产生0字节的wal.log（RandomAccessFile("rw") 自动创建），故checkpoint目录有且仅有这个空WAL。
        try (LsmStorageEngine e = open(srcDir)) {
            // 故意不写入——memtable空
            e.checkpoint(checkpointDir);

            // 源目录：仅有Wal构造产生的0字节wal.log，无任何SSTable/MANIFEST
            assertThat(fileCount(srcDir, ".sst")).isZero();
            assertThat(Files.exists(srcDir.resolve("MANIFEST"))).as("无flush → 无MANIFEST").isFalse();

            // checkpoint目录：仅复制已存在的空WAL；无SSTable（源就没有）
            assertThat(Files.exists(checkpointDir)).isTrue();
            assertThat(fileCount(checkpointDir, ".sst")).isZero();
            assertThat(fileCount(checkpointDir, ".log")).isEqualTo(1);
        }
    }

    @Test
    void checkpointAfterSizeFlushIsIdempotent(@TempDir Path srcDir, @TempDir Path checkpointDir) throws IOException {
        // 已经手动flush过（size触发）的状态下checkpoint：不应重复flush
        try (LsmStorageEngine e = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024))) {
            e.open(StorageOptions.createAt(srcDir));
            ColumnFamilyHandle cf = e.columnFamily("kv-data");

            for (int i = 0; i < 3; i++) {
                e.put(cf, b("k" + i), b("v" + i));
            }
            e.flush(true); // 手动flush

            long sstCountBefore = fileCount(srcDir, ".sst");
            assertThat(sstCountBefore).isEqualTo(1);

            e.checkpoint(checkpointDir);

            // 验证：checkpoint后SSTable数仍为1（checkpoint flush看到memtable空，no-op）
            assertThat(fileCount(srcDir, ".sst")).as("checkpoint不重复flush").isEqualTo(sstCountBefore);
        }
    }
}