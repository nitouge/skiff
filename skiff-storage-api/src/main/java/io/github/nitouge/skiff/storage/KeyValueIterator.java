package io.github.nitouge.skiff.storage;

/**
 * 某个Column Family上的有序键值游标（cursor）。
 *
 * <p>自研LSM引擎必须实现真正的归并迭代器（merging iterator），能够透明遍历
 * MemTable与各层SSTable；因此 {@link StorageEngine} 不提供 {@code scan()} 等
 * 物化接口，所有范围查询均建立在迭代器之上。
 *
 * <p>采用与RocksDB一致的有状态迭代协议（stateful iterator protocol）：
 * 调用方先通过某个 {@code seekXxx} 方法完成定位，再以 {@link #isValid()} 判断当前
 * 是否指向有效键值；仅当 {@code isValid()} 返回 {@code true} 时，
 * {@link #key()} 与 {@link #value()} 才可调用。
 *
 * <p>{@link #seek(byte[])} 定位到首个大于等于（&ge;）{@code target} 的键；
 * {@link #next()} 前进到下一个键，越过末尾后迭代器变为无效（invalid）。
 * 遍历顺序始终按用户键（user key）升序。
 */
public interface KeyValueIterator extends AutoCloseable {

    void seekToFirst();

    void seekToLast();

    void seek(byte[] target);

    boolean isValid();

    void next();

    byte[] key();

    byte[] value();

    @Override
    void close();
}
