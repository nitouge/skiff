package io.github.nitouge.skiff.storage.rocksdb;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.WriteBatch;
import org.rocksdb.RocksDBException;

/**
 * 把RocksDB的 {@link org.rocksdb.WriteBatch} 包装为SPI的 {@link WriteBatch}（原子提交一组变更）。
 */
final class RocksWriteBatch implements WriteBatch {

    private final org.rocksdb.WriteBatch batch = new org.rocksdb.WriteBatch();

    @Override
    public void put(ColumnFamilyHandle cf, byte[] key, byte[] value) {
        try {
            batch.put(handle(cf), key, value);
        } catch (RocksDBException e) {
            throw new StorageException("writebatch put failed", e);
        }
    }

    @Override
    public void delete(ColumnFamilyHandle cf, byte[] key) {
        try {
            batch.delete(handle(cf), key);
        } catch (RocksDBException e) {
            throw new StorageException("writebatch delete failed", e);
        }
    }

    @Override
    public void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive) {
        try {
            batch.deleteRange(handle(cf), beginInclusive, endExclusive);
        } catch (RocksDBException e) {
            throw new StorageException("writebatch deleteRange failed", e);
        }
    }

    @Override
    public int count() {
        return batch.count();
    }

    @Override
    public void close() {
        batch.close();
    }

    /** 暴露底层batch，供 {@link RocksDbStorageEngine} 在提交时传给 {@code db.write(...)}。 */
    org.rocksdb.WriteBatch raw() {
        return batch;
    }

    // cf必须来自同一RocksDB引擎；否则下转型（downcast）失败。
    private static org.rocksdb.ColumnFamilyHandle handle(ColumnFamilyHandle cf) {
        return ((RocksColumnFamilyHandle) cf).handle();
    }
}
