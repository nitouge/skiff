package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.raft.ApplyContext;

/**
 * {@link ApplyContext} 的不可变载体（immutable carrier）实现：apply循环每应用一条已提交entry
 * 即构造一个，把该entry的 {@code index}/{@code term} 与共享的 {@link WriteBatch} 一并交给状态机。
 *
 * <p>仅由单线程的apply循环创建并使用，故无需额外同步。
 */
public record ApplyContextImpl(long index, long term, WriteBatch batch) implements ApplyContext {

}
