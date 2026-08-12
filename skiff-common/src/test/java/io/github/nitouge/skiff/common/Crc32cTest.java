package io.github.nitouge.skiff.common;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class Crc32cTest {

    @Test
    void matchesKnownCastagnoliVector() {
        // 标准CRC-32C测试向量："123456789" → 0xE3069283。
        int crc = Crc32c.compute("123456789".getBytes(StandardCharsets.UTF_8));
        assertThat(crc).isEqualTo(0xE3069283);
    }

    @Test
    void emptyInputIsZero() {
        assertThat(Crc32c.compute(new byte[0])).isEqualTo(0);
    }

    @Test
    void detectsSingleBitFlip() {
        byte[] a = "the quick brown fox".getBytes(StandardCharsets.UTF_8);
        byte[] b = a.clone();
        b[5] ^= 0x01;
        assertThat(Crc32c.compute(a)).isNotEqualTo(Crc32c.compute(b));
    }

    @Test
    void offsetAndLengthRespected() {
        byte[] data = "XX123456789YY".getBytes(StandardCharsets.UTF_8);
        assertThat(Crc32c.compute(data, 2, 9)).isEqualTo(0xE3069283);
    }
}
