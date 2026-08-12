package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.HybridFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.TimeFlushPolicy;

/** {@link StorageEngineFactory}，以 {@code "lsm"} 为键，经 {@link java.util.ServiceLoader} 发现（切换=配置变更）。 */
public final class LsmStorageEngineFactory implements StorageEngineFactory {

    @Override
    public String name() {
        return "lsm";
    }

    /** 构造并 {@code open} 后返回——返回的引擎已就绪可用；其 {@code close} 由调用方负责。 */
    @Override
    public StorageEngine create(StorageOptions options) {
        FlushPolicy policy = new HybridFlushPolicy(
                new SizeFlushPolicy(4L * 1024 * 1024),  // 4MB
                new TimeFlushPolicy(2 * 60 * 1000, System::currentTimeMillis)  // 2min
        );
        LsmStorageEngine engine = new LsmStorageEngine(policy);
        engine.open(options);
        return engine;
    }
}
