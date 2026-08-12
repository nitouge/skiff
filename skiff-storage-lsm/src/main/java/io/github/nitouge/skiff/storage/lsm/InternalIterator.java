package io.github.nitouge.skiff.storage.lsm;

/**
 * 一个数据源（MemTable或SSTable）按 {@link InternalKey#COMPARATOR} 有序产出 (internalKey, value) 的游标。
 * 这是LSM <b>归并迭代器</b>的输入——把多个有序源k路归并、对同一storageKey取seq最高者为当前值（SPI刻意不提供scan()正是为强制实现它）。
 * 构造后即定位在首元素。
 */
interface InternalIterator {

    /** 当前是否仍定位在有效元素上；为 {@code false} 时不得再调用其余三个方法。 */
    boolean valid();

    byte[] internalKey();

    byte[] value();

    /** 前进到下一元素；耗尽后 {@link #valid()} 转为 {@code false}。 */
    void next();
}
