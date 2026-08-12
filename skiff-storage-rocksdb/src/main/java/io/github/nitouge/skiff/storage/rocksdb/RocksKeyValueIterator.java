package io.github.nitouge.skiff.storage.rocksdb;

import io.github.nitouge.skiff.storage.KeyValueIterator;
import org.rocksdb.RocksIterator;

/**
 * 把RocksDB的 {@link RocksIterator} 包装为存储SPI的 {@link KeyValueIterator}：每个方法都是直接
 * 透传，游标语义（有状态、先seek后isValid、升序）由 {@link KeyValueIterator} 契约定义。
 *
 * <p>{@link RocksIterator} 持有原生（native）资源，因此 {@link #close} 必须被调用以释放它；本类不做额外的生命周期管理。
 */
final class RocksKeyValueIterator implements KeyValueIterator {

    private final RocksIterator it;

    RocksKeyValueIterator(RocksIterator it) {
        this.it = it;
    }

    @Override
    public void seekToFirst() {
        it.seekToFirst();
    }

    @Override
    public void seekToLast() {
        it.seekToLast();
    }

    @Override
    public void seek(byte[] target) {
        it.seek(target);
    }

    @Override
    public boolean isValid() {
        return it.isValid();
    }

    @Override
    public void next() {
        it.next();
    }

    @Override
    public byte[] key() {
        return it.key();
    }

    @Override
    public byte[] value() {
        return it.value();
    }

    @Override
    public void close() {
        it.close();
    }
}
