package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.WriteBatch;

import java.util.ArrayList;
import java.util.List;

/**
 * LSM的 {@link WriteBatch}：暂存一组变更，由 {@link LsmStorageEngine#write} 分配连续sequence、作为<b>一条</b>
 * WAL记录原子落盘后再应用到MemTable（崩溃原子）。
 */
final class LsmWriteBatch implements WriteBatch {

    /** 暂存的一条变更（CF + 类型 + key/begin + value/end）。 */
    record Staged(LsmColumnFamilyHandle cf, byte type, byte[] a, byte[] b) {
    }

    private final List<Staged> staged = new ArrayList<>();

    // key/value在此clone()：变更要暂存到write()才落盘，必须与调用方数组解耦，防其事后被改。
    @Override
    public void put(ColumnFamilyHandle cf, byte[] key, byte[] value) {
        staged.add(new Staged((LsmColumnFamilyHandle) cf, LsmMutation.PUT, key.clone(), value.clone()));
    }

    @Override
    public void delete(ColumnFamilyHandle cf, byte[] key) {
        staged.add(new Staged((LsmColumnFamilyHandle) cf, LsmMutation.DELETE, key.clone(), null));
    }

    @Override
    public void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive) {
        staged.add(
                new Staged(
                        (LsmColumnFamilyHandle) cf, LsmMutation.RANGE_DELETE,
                        beginInclusive.clone(), endExclusive.clone()));
    }

    @Override
    public int count() {
        return staged.size();
    }

    List<Staged> staged() {
        return staged;
    }

    @Override
    public void close() {
        staged.clear();
    }
}
