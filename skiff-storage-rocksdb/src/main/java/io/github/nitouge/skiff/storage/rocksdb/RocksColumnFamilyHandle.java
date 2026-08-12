package io.github.nitouge.skiff.storage.rocksdb;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;

/**
 * 把RocksDB原生的column family句柄包装为引擎无关的SPI {@link ColumnFamilyHandle}。
 *
 * <p>对外只暴露 {@link #name()}；底层的 {@code org.rocksdb.ColumnFamilyHandle}
 * 仅通过包内可见的 {@link #handle()} 回传给RocksDB引擎实现，不泄露到SPI之外。
 */
record RocksColumnFamilyHandle(String name, org.rocksdb.ColumnFamilyHandle handle) implements ColumnFamilyHandle {

    /** 取出底层RocksDB句柄，供本包内的引擎实现直接调用RocksDB API。 */
    @Override
    public org.rocksdb.ColumnFamilyHandle handle() {
        return handle;
    }
}
