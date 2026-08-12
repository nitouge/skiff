/**
 * 构建在 {@link io.github.nitouge.skiff.storage.StorageEngine} 之上的KV状态机 {@link io.github.nitouge.skiff.raft.StateMachine} ：
 * 通过 {@link io.github.nitouge.skiff.storage.raft.ApplyContext} 实现崩溃原子的幂等apply、按client的session
 * 去重、包含session表的snapshot保存/加载。
 */
package io.github.nitouge.skiff.statemachine;
