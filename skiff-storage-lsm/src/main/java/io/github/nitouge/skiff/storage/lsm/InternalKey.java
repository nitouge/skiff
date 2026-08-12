package io.github.nitouge.skiff.storage.lsm;

import java.util.Comparator;

/**
 * 自研LSM的<b>内部键（internal key）</b>编码与比较器。
 *
 * <p>布局：{@code internalKey = storageKey || trailer(8 字节大端)}，其中 {@code trailer = (sequence << 8) | type}
 * （sequence取56位、type取低8位）。{@link #storageKey} 是列族前缀 + 用户键（列族隔离见 {@code LsmStore}）。
 *
 * <p><b>比较规则（决定多版本如何排序）：</b>先按 {@link #storageKey} 字节字典序<b>升序</b>；同一 {@link #storageKey}
 * 内按 {@code sequence} <b>降序</b>（最新版本最先被看到）——这正是归并迭代器“对同一user_key取第一条即当前值”的基础。
 * type：{@link #VALUE} / {@link #DELETION}（点删除墓碑）。
 */
public final class InternalKey {

    public static final byte VALUE = 1;
    public static final byte DELETION = 2;

    /** 查找用的最大sequence（构造“不大于某storageKey的所有版本中最新者”的seek目标）。 */
    public static final long MAX_SEQUENCE = (1L << 56) - 1;

    /** internal-key比较器：storageKey升序，同storageKey内sequence降序。 */
    public static final Comparator<byte[]> COMPARATOR = InternalKey::compare;

    private InternalKey() {
    }

    /** 编码：{@code storageKey || bigEndian8((seq<<8)|type)}。 */
    public static byte[] encode(byte[] storageKey, long sequence, byte type) {
        byte[] out = new byte[storageKey.length + 8];
        System.arraycopy(storageKey, 0, out, 0, storageKey.length);
        long trailer = (sequence << 8) | (type & 0xFF);
        putLongBE(out, storageKey.length, trailer);
        return out;
    }

    /** 构造仅含storageKey、sequence、type=0xFF的seek目标，用于定位“seq ≤ 给定sequence的最新版本”。 */
    public static byte[] seekTarget(byte[] storageKey, long sequence) {
        return encode(storageKey, sequence, (byte) 0xFF); // type=0xFF使同seq时排在VALUE/DELETION之前
    }

    public static byte[] storageKey(byte[] internalKey) {
        byte[] sk = new byte[internalKey.length - 8];
        System.arraycopy(internalKey, 0, sk, 0, sk.length);
        return sk;
    }

    public static int storageKeyLength(byte[] internalKey) {
        return internalKey.length - 8;
    }

    public static long sequence(byte[] internalKey) {
        return trailer(internalKey) >>> 8;
    }

    public static byte type(byte[] internalKey) {
        return (byte) (trailer(internalKey) & 0xFF);
    }

    private static long trailer(byte[] internalKey) {
        return getLongBE(internalKey, internalKey.length - 8);
    }

    /** internal-key比较：storageKey字节字典序升序；同storageKey内trailer（含seq）降序。 */
    public static int compare(byte[] a, byte[] b) {
        int aLen = a.length - 8;
        int bLen = b.length - 8;
        int cmp = compareBytes(a, 0, aLen, b, 0, bLen);
        if (cmp != 0) {
            return cmp;
        }
        // 同storageKey：trailer（seq<<8|type）大者在前 → 降序。
        return Long.compareUnsigned(trailer(b), trailer(a));
    }

    /** 无符号字节字典序比较两个区间。 */
    public static int compareBytes(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen) {
        int n = Math.min(aLen, bLen);
        for (int i = 0; i < n; i++) {
            int x = a[aOff + i] & 0xFF;
            int y = b[bOff + i] & 0xFF;
            if (x != y) {
                return x - y;
            }
        }
        return aLen - bLen;
    }

    public static int compareStorageKeys(byte[] a, byte[] b) {
        return compareBytes(a, 0, a.length, b, 0, b.length);
    }

    static void putLongBE(byte[] buf, int off, long v) {
        for (int i = 7; i >= 0; i--) {
            buf[off + i] = (byte) (v & 0xFF);
            v >>>= 8;
        }
    }

    static long getLongBE(byte[] buf, int off) {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v = (v << 8) | (buf[off + i] & 0xFF);
        }
        return v;
    }
}
