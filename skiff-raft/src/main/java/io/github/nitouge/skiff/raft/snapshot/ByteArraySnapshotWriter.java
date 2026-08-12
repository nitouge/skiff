package io.github.nitouge.skiff.raft.snapshot;

import io.github.nitouge.skiff.raft.SnapshotWriter;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;

/**
 * 把状态机snapshot字节累积进内存缓冲的 {@link SnapshotWriter}。{@code RaftNode} 用它在apply线程
 * 上内联取快照，得到可供InstallSnapshot分块发送的字节。生产环境若snapshot很大可改为文件后端，
 * 但快照都不大，内存缓冲足够且对sim/真实集群通用。
 */
public final class ByteArraySnapshotWriter implements SnapshotWriter {

    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

    @Override
    public OutputStream stream() {
        return buffer;
    }

    public byte[] toByteArray() {
        return buffer.toByteArray();
    }
}
