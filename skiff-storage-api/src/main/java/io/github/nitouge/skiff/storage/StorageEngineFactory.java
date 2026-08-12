package io.github.nitouge.skiff.storage;

/**
 * 通过 {@link java.util.ServiceLoader} 发现的工厂（factory）。各实现以 {@link #name()}
 * （{@code "rocksdb"} / {@code "lsm"}）为键；skiff-server在运行时选择其中一个，这正是LSM
 * 切换成为一次配置变更、而非代码变更的原因。
 */
public interface StorageEngineFactory {

    /** 选择键（selection key），与配置 {@code node.storageEngine} 逐字匹配；须在所有实现间唯一。 */
    String name();

    /** 打开一个新的引擎实例（每次调用一个）；调用方持有其生命周期，负责 {@code close}。 */
    StorageEngine create(StorageOptions options);
}
