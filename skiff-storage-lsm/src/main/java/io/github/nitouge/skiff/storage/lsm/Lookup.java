package io.github.nitouge.skiff.storage.lsm;

/**
 * 单个数据源对一次点查的结果：是否命中该storageKey的点版本、命中是否为墓碑（删除）、值、以及该版本的sequence。
 * 引擎跨层（MemTable + 各SSTable）比较各 {@code seq} 取最新者，并与覆盖该键的范围墓碑seq比较得出最终可见值。
 */
record Lookup(boolean found, boolean deleted, byte[] value, long seq) {

    // 未命中哨兵：found=false，seq=-1（小于任何真实sequence，故比较取最新者时永不胜出）。
    static final Lookup ABSENT = new Lookup(false, false, null, -1);
}
