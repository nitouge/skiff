package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SsTableTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void getAndIterateRoundTrip(@TempDir Path dir) {
        MemTable mt = new MemTable();
        mt.put(b("a"), 1, b("1"));
        mt.put(b("b"), 2, b("2"));
        mt.put(b("c"), 3, b("3"));
        mt.delete(b("b"), 4); // b在seq 4被删（最新版本是墓碑）
        Path f = dir.resolve(Manifest.sstableName(1));
        SsTableWriter.write(f, mt.internalIterator(), mt.rangeTombstones(), 10);

        try (SsTableReader r = new SsTableReader(f)) {
            assertThat(r.get(b("a"), InternalKey.MAX_SEQUENCE).value()).isEqualTo(b("1"));
            Lookup bl = r.get(b("b"), InternalKey.MAX_SEQUENCE);
            assertThat(bl.found()).isTrue();
            assertThat(bl.deleted()).as("b 最新版本是墓碑").isTrue();
            assertThat(r.get(b("c"), InternalKey.MAX_SEQUENCE).value()).isEqualTo(b("3"));
            assertThat(r.get(b("z"), InternalKey.MAX_SEQUENCE).found()).isFalse();

            // internalIterator产出全部版本（含历史b@2与墓碑b@4），按internal-key序。
            List<String> sks = new ArrayList<>();
            for (InternalIterator it = r.internalIterator(); it.valid(); it.next()) {
                sks.add(new String(InternalKey.storageKey(it.internalKey()), StandardCharsets.UTF_8)
                        + "@" + InternalKey.sequence(it.internalKey()));
            }
            assertThat(sks).containsExactly("a@1", "b@4", "b@2", "c@3");
        }
    }

    @Test
    void openingCorruptSsTableDoesNotLeakFileHandle(@TempDir Path dir) throws IOException {
        MemTable mt = new MemTable();
        mt.put(b("a"), 1, b("1"));
        Path f = dir.resolve(Manifest.sstableName(7));
        SsTableWriter.write(f, mt.internalIterator(), mt.rangeTombstones(), 10);

        // 损坏footer末尾的MAGIC（最后8字节）→ 构造器在bad-magic处抛StorageException（raf已打开）。
        try (RandomAccessFile raf = new RandomAccessFile(f.toFile(), "rw")) {
            raf.seek(raf.length() - 8);
            raf.writeLong(0xDEADBEEFCAFEBABEL);
        }

        assertThatThrownBy(() -> new SsTableReader(f)).isInstanceOf(StorageException.class);

        // 关键：失败的open必须已关闭raf——否则Windows上句柄持锁、删除会失败。
        assertThat(Files.deleteIfExists(f)).as("失败的open未泄漏文件句柄（可立即删除）").isTrue();
    }

    @Test
    void bloomFilterSkipsBlockReadsForAbsentKeys(@TempDir Path dir) {
        MemTable mt = new MemTable();
        for (int i = 0; i < 500; i++) {
            mt.put(b(String.format("key%04d", i)), i + 1, b("v" + i));
        }
        Path f = dir.resolve(Manifest.sstableName(1));
        SsTableWriter.write(f, mt.internalIterator(), List.of(), 10);

        try (SsTableReader r = new SsTableReader(f)) {
            long before = r.blockReads();
            for (int i = 0; i < 500; i++) {
                r.get(b("absent" + i), InternalKey.MAX_SEQUENCE); // 全部不存在
            }
            long absentReads = r.blockReads() - before;
            // ~10 bits/key ≈ 1% FPR → 500次缺失查询只有极少数（~5）会假阳性而真正读块。
            assertThat(absentReads).as("bloom跳过绝大多数缺失键的data块读").isLessThan(50);

            long beforePresent = r.blockReads();
            assertThat(r.get(b("key0250"), InternalKey.MAX_SEQUENCE).value()).isEqualTo(b("v250"));
            assertThat(r.blockReads()).as("命中键会读data块").isGreaterThan(beforePresent);
        }
    }
}
