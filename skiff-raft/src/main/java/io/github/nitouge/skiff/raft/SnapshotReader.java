package io.github.nitouge.skiff.raft;

import java.io.IOException;
import java.io.InputStream;

/**
 * {@link StateMachine} 恢复其snapshot字节的来源source（在apply线程上内联执行）。
 */
public interface SnapshotReader {

    InputStream stream() throws IOException;
}
