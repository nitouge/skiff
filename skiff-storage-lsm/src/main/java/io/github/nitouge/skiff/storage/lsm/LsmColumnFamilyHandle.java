package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;

import java.nio.charset.StandardCharsets;

/**
 * LSM的列族句柄。本引擎用<b>单一LSM核心</b>实现多列族——把列族隔离编码进storageKey前缀
 * {@code [nameLen:1][nameBytes]}（自描述、跨重开稳定、无需id映射）。于是不同CF的同名user key落在不相交的
 * 前缀区间，互不干扰；对某CF的迭代 = 在该前缀区间内扫描；{@code deleteRange} = 该前缀内的范围墓碑。单核心也让
 * 跨CF的WriteBatch天然原子（同一条WAL记录）。
 */
public final class LsmColumnFamilyHandle implements ColumnFamilyHandle {

    private final String name;
    private final byte[] prefix;

    LsmColumnFamilyHandle(String name) {
        byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
        // 名字长度写进单字节前缀头，故上限255（无符号字节最大值）。
        if (nameBytes.length > 255) {
            throw new IllegalArgumentException("column family name too long: " + name);
        }
        this.name = name;
        this.prefix = new byte[1 + nameBytes.length];
        prefix[0] = (byte) nameBytes.length;
        System.arraycopy(nameBytes, 0, prefix, 1, nameBytes.length);
    }

    @Override
    public String name() {
        return name;
    }

    byte[] prefix() {
        return prefix;
    }

    /** 该CF内user key对应的storageKey（前缀 + userKey）。 */
    byte[] storageKey(byte[] userKey) {
        byte[] sk = new byte[prefix.length + userKey.length];
        System.arraycopy(prefix, 0, sk, 0, prefix.length);
        System.arraycopy(userKey, 0, sk, prefix.length, userKey.length);
        return sk;
    }

    /** storageKey是否属于本CF（带本前缀）。 */
    boolean owns(byte[] storageKey) {
        if (storageKey.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (storageKey[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    /** 从属于本CF的storageKey中剥出user key。 */
    byte[] userKey(byte[] storageKey) {
        byte[] uk = new byte[storageKey.length - prefix.length];
        System.arraycopy(storageKey, prefix.length, uk, 0, uk.length);
        return uk;
    }
}
