package io.github.nitouge.skiff.storage.lsm;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WalTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static List<LsmMutation> replayAll(Path file) {
        List<LsmMutation> all = new ArrayList<>();
        Wal.replay(file, all::addAll);
        return all;
    }

    @Test
    void appendsAndReplaysBatches(@TempDir Path dir) {
        Path file = dir.resolve("wal.log");
        try (Wal wal = new Wal(file)) {
            wal.append(List.of(LsmMutation.put(1, b("a"), b("1")), LsmMutation.put(2, b("b"), b("2"))));
            wal.append(List.of(LsmMutation.delete(3, b("a")), LsmMutation.rangeDelete(4, b("x"), b("z"))));
        }
        List<LsmMutation> replayed = replayAll(file);
        assertThat(replayed).hasSize(4);
        assertThat(replayed.get(0).type()).isEqualTo(LsmMutation.PUT);
        assertThat(replayed.get(0).a()).isEqualTo(b("a"));
        assertThat(replayed.get(0).b()).isEqualTo(b("1"));
        assertThat(replayed.get(2).type()).isEqualTo(LsmMutation.DELETE);
        assertThat(replayed.get(2).b()).isNull();
        assertThat(replayed.get(3).type()).isEqualTo(LsmMutation.RANGE_DELETE);
        assertThat(replayed.get(3).a()).isEqualTo(b("x"));
        assertThat(replayed.get(3).b()).isEqualTo(b("z"));
    }

    @Test
    void tornTailIsDiscardedAndTruncated(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("wal.log");
        try (Wal wal = new Wal(file)) {
            wal.append(List.of(LsmMutation.put(1, b("a"), b("1"))));
            wal.append(List.of(LsmMutation.put(2, b("b"), b("2"))));
        }
        long goodLen;
        try (RandomAccessFile r = new RandomAccessFile(file.toFile(), "r")) {
            goodLen = r.length();
        }
        // 模拟崩溃：在末尾追加半条垃圾记录（撕裂尾部）。
        try (RandomAccessFile r = new RandomAccessFile(file.toFile(), "rw")) {
            r.seek(r.length());
            r.write(new byte[]{0, 0, 0, 20, 1, 2, 3}); // 自称payloadLen=20，实则只有3字节
        }
        long maxSeq = Wal.replay(file, batch -> {
        });
        // 仅两条完好记录被回放；撕裂尾部被截断 → 文件恢复到完好长度。
        assertThat(maxSeq).isEqualTo(2L);
        try (RandomAccessFile r = new RandomAccessFile(file.toFile(), "r")) {
            assertThat(r.length()).isEqualTo(goodLen);
        }
        assertThat(replayAll(file)).hasSize(2);
    }

    @Test
    void corruptedRecordStopsReplay(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("wal.log");
        try (Wal wal = new Wal(file)) {
            wal.append(List.of(LsmMutation.put(1, b("a"), b("1"))));
            wal.append(List.of(LsmMutation.put(2, b("b"), b("2"))));
        }
        // 翻转第二条记录payload中的一个字节 → CRC不符 → 回放在此停止（只保留第一条）。
        try (RandomAccessFile r = new RandomAccessFile(file.toFile(), "rw")) {
            r.seek(r.length() - 1);
            int last = r.read();
            r.seek(r.length() - 1);
            r.write(last ^ 0xFF);
        }
        assertThat(replayAll(file)).hasSize(1);
    }

    @Test
    void missingFileReplaysNothing(@TempDir Path dir) {
        assertThat(Wal.replay(dir.resolve("absent.log"), batch -> {
        })).isEqualTo(0L);
    }
}
