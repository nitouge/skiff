package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManifestTest {

    private static Path manifestPath(Path dir) {
        return dir.resolve(Manifest.FILE);
    }

    @Test
    void missingFile_returnsEmpty(@TempDir Path dir) {
        Manifest m = Manifest.read(manifestPath(dir));
        assertThat(m.nextFileNumber()).isEqualTo(1);
        assertThat(m.nextSequence()).isEqualTo(0);
        assertThat(m.sstableFiles()).isEmpty();
    }

    @Test
    void emptyManifest_roundTrips(@TempDir Path dir) {
        Path file = manifestPath(dir);
        Manifest.empty().write(file);
        Manifest read = Manifest.read(file);
        assertThat(read).isEqualTo(Manifest.empty());
    }

    @Test
    void nonEmptyManifest_roundTrips(@TempDir Path dir) {
        Path file = manifestPath(dir);
        Manifest original = new Manifest(42, 99, List.of(1L, 5L, 7L));
        original.write(file);
        Manifest read = Manifest.read(file);
        assertThat(read.nextFileNumber()).isEqualTo(42);
        assertThat(read.nextSequence()).isEqualTo(99);
        assertThat(read.sstableFiles()).containsExactly(1L, 5L, 7L);
    }

    @Test
    void singleSstable_roundTrips(@TempDir Path dir) {
        Path file = manifestPath(dir);
        Manifest original = new Manifest(2, 10, List.of(1L));
        original.write(file);
        assertThat(Manifest.read(file).sstableFiles()).containsExactly(1L);
    }

    @Test
    void corruptedPayload_throws(@TempDir Path dir) throws IOException {
        Path file = manifestPath(dir);
        new Manifest(42, 99, List.of(1L, 5L, 7L)).write(file);
        // 翻转payload中段的一个字节（nextFileNumber区域，位于HEADER_LEN之后）
        flipByte(file, Manifest.HEADER_LEN + 2);
        assertThatThrownBy(() -> Manifest.read(file))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("CRC mismatch");
    }

    @Test
    void corruptedFooter_throws(@TempDir Path dir) throws IOException {
        Path file = manifestPath(dir);
        new Manifest(42, 99, List.of(1L, 5L, 7L)).write(file);
        long size = Files.size(file);
        // 翻转末尾CRC的一个字节
        flipByte(file, (int) size - 1);
        assertThatThrownBy(() -> Manifest.read(file))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("CRC mismatch");
    }

    @Test
    void badMagic_throws(@TempDir Path dir) throws IOException {
        Path file = manifestPath(dir);
        Manifest.empty().write(file);
        // 破坏magic首字节
        flipByte(file, 0);
        assertThatThrownBy(() -> Manifest.read(file))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("magic");
    }

    @Test
    void wrongVersion_throws(@TempDir Path dir) throws IOException {
        Path file = manifestPath(dir);
        Manifest.empty().write(file);
        // version字段位于偏移8..11（大端int），把最低字节从1改成2
        byte[] raw = Files.readAllBytes(file);
        raw[11] = 2;
        Files.write(file, raw);
        assertThatThrownBy(() -> Manifest.read(file))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("version");
    }

    @Test
    void truncatedFile_throws(@TempDir Path dir) throws IOException {
        Path file = manifestPath(dir);
        Manifest.empty().write(file);
        // 截断到不足最小合法长度
        Files.write(file, new byte[10]);
        assertThatThrownBy(() -> Manifest.read(file))
                .isInstanceOf(StorageException.class);
    }

    /** 翻转文件中指定偏移的一个字节（XOR 0xFF），用于模拟位翻转损坏。 */
    private static void flipByte(Path file, int offset) throws IOException {
        byte[] raw = Files.readAllBytes(file);
        raw[offset] = (byte) (raw[offset] ^ 0xFF);
        Files.write(file, raw);
    }
}
