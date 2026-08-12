package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.storage.raft.RaftMetaStorage;

/**
 * 进程内、易失（volatile）的 {@link RaftMetaStorage}——Raft元数据后端。{@code setTermAndVote}
 * 在此处天然原子（单线程 + 同步写两个字段）；RocksDB后端才需要一个真正的、已fsync的batch。
 *
 * <p>{@code lastApplied} 不由meta持有：它完全由状态机拥有（{@code StateMachine.lastAppliedIndex()}）。
 */
public final class InMemoryRaftMeta implements RaftMetaStorage {

    private long currentTerm = 0;
    private String votedFor = null; // null表示本term尚未投票
    private SnapshotMeta snapshotMeta = SnapshotMeta.getDefaultInstance();
    private long firstLogIndex = 1; // 压缩后的逻辑第一条index（log从1开始编号），压缩时前移

    @Override
    public long currentTerm() {
        return currentTerm;
    }

    @Override
    public String votedFor() {
        return votedFor;
    }

    @Override
    public void setTermAndVote(long term, String votedFor) {
        this.currentTerm = term;
        this.votedFor = votedFor;
    }

    @Override
    public SnapshotMeta snapshotMeta() {
        return snapshotMeta;
    }

    @Override
    public void setSnapshotMeta(SnapshotMeta meta) {
        this.snapshotMeta = meta;
    }

    @Override
    public long firstLogIndex() {
        return firstLogIndex;
    }

    @Override
    public void setFirstLogIndex(long index) {
        this.firstLogIndex = index;
    }
}
