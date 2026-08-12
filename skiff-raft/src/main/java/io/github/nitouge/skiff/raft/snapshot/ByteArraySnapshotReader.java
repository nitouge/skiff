package io.github.nitouge.skiff.raft.snapshot;

import io.github.nitouge.skiff.raft.SnapshotReader;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

/**
 * 把一段内存字节包装成可读流的 {@link SnapshotReader}，供状态机在apply线程上恢复snapshot——
 * 与 {@link ByteArraySnapshotWriter} 对称。字节通常来自本地取快照或InstallSnapshot收齐的分块；
 * 内部以 {@link ByteArrayInputStream} 暴露，不复制底层数组。
 */
public final class ByteArraySnapshotReader implements SnapshotReader {

    private final byte[] bytes;

    public ByteArraySnapshotReader(byte[] bytes) {
        this.bytes = bytes;
    }

    @Override
    public InputStream stream() {
        return new ByteArrayInputStream(bytes);
    }
}
