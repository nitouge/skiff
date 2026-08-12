package io.github.nitouge.skiff.raft;

import java.io.IOException;
import java.io.OutputStream;

/**
 * {@link StateMachine} 写入其snapshot字节的目标sink（在apply线程上内联执行）。
 */
public interface SnapshotWriter {

    OutputStream stream() throws IOException;
}
