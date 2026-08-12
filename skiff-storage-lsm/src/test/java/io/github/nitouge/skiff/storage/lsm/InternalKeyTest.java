package io.github.nitouge.skiff.storage.lsm;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class InternalKeyTest {

    private static byte[] k(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void roundTripsStorageKeySeqType() {
        byte[] ik = InternalKey.encode(k("hello"), 42, InternalKey.VALUE);
        assertThat(InternalKey.storageKey(ik)).isEqualTo(k("hello"));
        assertThat(InternalKey.sequence(ik)).isEqualTo(42L);
        assertThat(InternalKey.type(ik)).isEqualTo(InternalKey.VALUE);
    }

    @Test
    void ordersByStorageKeyAscThenSequenceDesc() {
        // 同storageKey的多版本：高seq在前；不同storageKey：字节字典序。
        List<byte[]> keys = new ArrayList<>();
        keys.add(InternalKey.encode(k("k"), 3, InternalKey.VALUE));
        keys.add(InternalKey.encode(k("k"), 5, InternalKey.VALUE));
        keys.add(InternalKey.encode(k("z"), 9, InternalKey.VALUE));
        keys.add(InternalKey.encode(k("k"), 1, InternalKey.DELETION));
        keys.sort(InternalKey.COMPARATOR);

        // 期望：k@5, k@3, k@1, z@9
        assertThat(InternalKey.storageKey(keys.get(0))).isEqualTo(k("k"));
        assertThat(InternalKey.sequence(keys.get(0))).isEqualTo(5L);
        assertThat(InternalKey.sequence(keys.get(1))).isEqualTo(3L);
        assertThat(InternalKey.sequence(keys.get(2))).isEqualTo(1L);
        assertThat(InternalKey.storageKey(keys.get(3))).isEqualTo(k("z"));
    }

    @Test
    void eightByteBigEndianStorageKeysSortNumerically() {
        List<byte[]> keys = new ArrayList<>();
        for (long n : new long[]{3, 1, 2, 10, 256}) {
            byte[] sk = new byte[8];
            InternalKey.putLongBE(sk, 0, n);
            keys.add(InternalKey.encode(sk, 1, InternalKey.VALUE));
        }
        keys.sort(InternalKey.COMPARATOR);
        List<Long> seen = new ArrayList<>();
        for (byte[] ik : keys) {
            seen.add(InternalKey.getLongBE(InternalKey.storageKey(ik), 0));
        }
        assertThat(seen).containsExactly(1L, 2L, 3L, 10L, 256L);
    }
}
