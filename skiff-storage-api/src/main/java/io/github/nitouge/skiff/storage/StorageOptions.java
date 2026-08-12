package io.github.nitouge.skiff.storage;

import java.nio.file.Path;
import java.util.Objects;

/**
 * 打开 {@link StorageEngine} 时使用的选项。刻意保持精简；durability（持久性）/cache
 * 调优相关字段会在RocksDB和LSM阶段加入。
 */
public record StorageOptions(Path dir, boolean createIfMissing) {

    public StorageOptions {
        Objects.requireNonNull(dir, "dir");
    }

    // 便捷工厂：createIfMissing=true，即目录不存在时自动创建。
    public static StorageOptions createAt(Path dir) {
        return new StorageOptions(dir, true);
    }
}
