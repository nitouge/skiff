package io.github.nitouge.skiff.storage;

/**
 * 存储引擎故障（I/O、native 错误、数据损坏）的非受检（unchecked）包装异常。
 *
 * <p>{@link StorageEngine} SPI引擎无关的统一失败类型：RocksDB与自研LSM实现
 * 都把底层异常包装成它向上抛，使调用方无需感知具体引擎。
 */
public class StorageException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public StorageException(String message) {
        super(message);
    }

    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
