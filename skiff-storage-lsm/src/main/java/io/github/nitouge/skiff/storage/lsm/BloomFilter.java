package io.github.nitouge.skiff.storage.lsm;

/**
 * 标准bloom filter：建在SSTable的storageKey集合上，point get时先过它——若判定“一定不存在”即可<b>跳过整张
 * SSTable的磁盘读</b>（约10 bits/key → ~1%假阳性）。绝无假阴性（在的一定说“可能在”），故只省读、不丢数据。
 *
 * <p>用双哈希（double hashing）{@code g_i = h1 + i*h2} 生成k个探测位（k ≈ bitsPerKey·ln2）。
 */
final class BloomFilter {

    private final int numBits;
    private final int numProbes;
    private final byte[] bits;

    private BloomFilter(int numBits, int numProbes, byte[] bits) {
        this.numBits = numBits;
        this.numProbes = numProbes;
        this.bits = bits;
    }

    static BloomFilter build(Iterable<byte[]> storageKeys, int count, int bitsPerKey) {
        int nbits = Math.max(64, count * bitsPerKey);
        nbits = (nbits + 7) & ~7; // 向上取整到字节
        int probes = Math.max(1, Math.min(30, (int) Math.round(bitsPerKey * 0.69)));
        byte[] b = new byte[nbits / 8];
        for (byte[] key : storageKeys) {
            set(b, nbits, probes, key);
        }
        return new BloomFilter(nbits, probes, b);
    }

    boolean mightContain(byte[] storageKey) {
        long h = hash(storageKey);
        int h1 = (int) h;
        int h2 = (int) (h >>> 32) | 1; // 奇delta，保证遍历
        for (int i = 0; i < numProbes; i++) {
            int bit = Math.floorMod(h1 + i * h2, numBits);
            if ((bits[bit >>> 3] & (1 << (bit & 7))) == 0) {
                return false;
            }
        }
        return true;
    }

    private static void set(byte[] bits, int numBits, int numProbes, byte[] key) {
        long h = hash(key);
        int h1 = (int) h;
        int h2 = (int) (h >>> 32) | 1;
        for (int i = 0; i < numProbes; i++) {
            int bit = Math.floorMod(h1 + i * h2, numBits);
            bits[bit >>> 3] |= (byte) (1 << (bit & 7));
        }
    }

    /** 64位混合哈希（足够分散，bloom对哈希质量不敏感）。 */
    private static long hash(byte[] key) {
        long h = 1125899906842597L;
        for (byte b : key) {
            h = 31 * h + (b & 0xFF);
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        return h;
    }

    // ---- 序列化：[numBits:int][numProbes:int][bits...] ----

    byte[] serialize() {
        byte[] out = new byte[8 + bits.length];
        putInt(out, 0, numBits);
        putInt(out, 4, numProbes);
        System.arraycopy(bits, 0, out, 8, bits.length);
        return out;
    }

    static BloomFilter deserialize(byte[] data, int off, int len) {
        int numBits = getInt(data, off);
        int numProbes = getInt(data, off + 4);
        byte[] bits = new byte[len - 8];
        System.arraycopy(data, off + 8, bits, 0, bits.length);
        return new BloomFilter(numBits, numProbes, bits);
    }

    private static void putInt(byte[] b, int off, int v) {
        b[off] = (byte) (v >>> 24);
        b[off + 1] = (byte) (v >>> 16);
        b[off + 2] = (byte) (v >>> 8);
        b[off + 3] = (byte) v;
    }

    private static int getInt(byte[] b, int off) {
        return ((b[off] & 0xFF) << 24) | ((b[off + 1] & 0xFF) << 16) | ((b[off + 2] & 0xFF) << 8) | (b[off + 3] & 0xFF);
    }
}
