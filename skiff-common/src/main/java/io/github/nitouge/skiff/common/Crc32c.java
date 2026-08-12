package io.github.nitouge.skiff.common;

/**
 * 手写的Castagnoli CRC-32C（多项式 {@code 0x1EDC6F41}，反射实现）——用于自研LSM引擎的WAL记录与
 * SSTable块的完整性校验/撕裂尾部（torn-tail）检测。
 *
 * <p>为何手写而非用 {@link  java.util.zip.CRC32C}：① 它是Java 9+ API；②（更重要）手写实现让
 * checksum在不同引擎/JDK/平台间保持<b>逐位一致</b>，从而SSTable/WAL文件可移植、可复现。表驱动、单遍。
 */
public final class Crc32c {

    /** 反射后的Castagnoli多项式（{@code 0x1EDC6F41} 的位反转）。 */
    private static final int POLY = 0x82F63B78;
    private static final int[] TABLE = new int[256];

    static {
        // 预计算每个字节的CRC余数（反射式逐位除法），把compute的内层8次移位折叠成一次查表。
        for (int n = 0; n < 256; n++) {
            int c = n;
            for (int k = 0; k < 8; k++) {
                c = (c & 1) != 0 ? (POLY ^ (c >>> 1)) : (c >>> 1);
            }
            TABLE[n] = c;
        }
    }

    private Crc32c() {
    }

    public static int compute(byte[] data) {
        return compute(data, 0, data.length);
    }

    public static int compute(byte[] data, int offset, int length) {
        // 标准初值/终值：以全1起始、结果再取反，使前导零字节也能影响校验值（CRC-32C约定）。
        int crc = 0xFFFFFFFF;
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            crc = TABLE[(crc ^ data[i]) & 0xFF] ^ (crc >>> 8);
        }
        return crc ^ 0xFFFFFFFF;
    }
}
