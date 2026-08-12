package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.core.RaftCore;
import io.github.nitouge.skiff.raft.core.RaftState;
import io.github.nitouge.skiff.raft.core.StepResult;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 回归（review确认bug）：follower压缩了前缀但保留尾部时，leader探测到其快照边界<b>之下</b>的
 * {@code prevLogIndex}，{@code onAppendEntries} 绝不能对已被压缩的index调 {@code termAt}（会越界抛出 →
 * follower永久拒绝、leader无限重试同一探测 → 卡死）。应优雅回失败、把 {@code conflictIndex} 指到
 * {@code firstLogIndex}，引导leader退到快照边界后经AppendEntries追平。
 */
class AppendEntriesBelowSnapshotBoundaryM8Test {

    @Test
    void probeBelowCompactedBoundaryReturnsConflictInsteadOfThrowing() {
        InMemoryRaftMeta meta = new InMemoryRaftMeta();
        InMemoryRaftLog log = new InMemoryRaftLog(meta);
        for (long i = 1; i <= 5; i++) {
            log.appendEntries(List.of(entry(i, 1)));
        }
        // 压缩到边界 3：firstLogIndex=4，保留尾部 [4,5]。
        meta.setSnapshotMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(3).setLastIncludedTerm(1).build());
        log.truncatePrefix(4);
        meta.setTermAndVote(1, null);

        RaftCore core = new RaftCore(NodeId.of("n1"), cluster(), log, meta, RaftTiming.defaults(), new Random(1));
        RaftState st = new RaftState();
        core.start(st, new StepResult());

        // prevLogIndex=2在边界3之下、且不是边界——绝不能抛，应回失败并把conflictIndex指到firstLogIndex。
        AppendEntriesResponse below = core.onAppendEntries(st, append(2, 1), new StepResult());
        assertThat(below.getSuccess()).isFalse();
        assertThat(below.getConflictIndex()).as("引导leader退到firstLogIndex").isEqualTo(4L);

        // leader 据此退到 prevLogIndex=3=快照边界（termAt 可服务）→ 成功。
        AppendEntriesResponse atBoundary = core.onAppendEntries(st, append(3, 1), new StepResult());
        assertThat(atBoundary.getSuccess()).as("退到快照边界后AppendEntries成功").isTrue();
    }

    private static ClusterConfig cluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        peers.put(NodeId.of("n2"), new Endpoint("127.0.0.1", 7002));
        peers.put(NodeId.of("n3"), new Endpoint("127.0.0.1", 7003));
        return new ClusterConfig(peers);
    }

    private static LogEntry entry(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setType(EntryType.DATA).build();
    }

    private static AppendEntriesRequest append(long prevIndex, long prevTerm) {
        return AppendEntriesRequest.newBuilder()
                .setTerm(1)
                .setLeaderId("n2")
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(prevTerm)
                .setLeaderCommit(3)
                .build();
    }
}
