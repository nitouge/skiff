package io.github.nitouge.skiff.storage.raft;

import io.github.nitouge.skiff.storage.WriteBatch;

/**
 * 为每个已提交（committed）的entry传递给 {@code StateMachine.apply}。状态机将其数据、新的
 * {@code lastApplied}（= {@link #index()}）以及任何session-dedup（会话去重）entry一并写入
 * {@link #batch()}；随后apply循环提交这一个batch，使apply具备崩溃原子性（crash-atomic）和幂等性（idempotent）。
 */
public interface ApplyContext {

    long index();

    long term();

    WriteBatch batch();
}
