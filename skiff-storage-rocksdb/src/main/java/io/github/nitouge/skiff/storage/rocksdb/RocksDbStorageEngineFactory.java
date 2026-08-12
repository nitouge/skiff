package io.github.nitouge.skiff.storage.rocksdb;

import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageOptions;

/**
 * {@link StorageEngineFactory}，以 {@code "rocksdb"} 为键，经 {@link java.util.ServiceLoader} 发现。
 */
public final class RocksDbStorageEngineFactory implements StorageEngineFactory {

    @Override
    public String name() {
        return "rocksdb";
    }

    /** 返回的引擎已 {@code open}，可直接使用；其生命周期归调用方，须负责 {@code close}。 */
    @Override
    public StorageEngine create(StorageOptions options) {
        RocksDbStorageEngine engine = new RocksDbStorageEngine();
        engine.open(options);
        return engine;
    }
}
