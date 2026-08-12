package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.core.RaftCore;
import io.github.nitouge.skiff.raft.core.RaftState;
import io.github.nitouge.skiff.raft.core.StepResult;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * 回归（review确认bug）：ReadIndex的leadership确认必须由<b>任何当前term的响应</b>推进——包括正在
 * 回退（log冲突）的follower的<b>拒绝</b>响应（它仍回显read_context、仍证明本term跟随本leader）。否则当某个
 * 回退中（或宕机）的follower的ack是凑够quorum所必需时，读会在leadership实际握持的情况下永久挂起。
 */
class ReadIndexBacktrackAckM9Test {

    @Test
    void rejectionStillAdvancesReadConfirmation() {
        InMemoryRaftMeta meta = new InMemoryRaftMeta();
        InMemoryRaftLog log = new InMemoryRaftLog(meta);
        RaftCore core = new RaftCore(NodeId.of("n1"), cluster(), log, meta, RaftTiming.defaults(), new Random(1));
        RaftState st = new RaftState();
        core.start(st, new StepResult());

        // 选主成为leader（先pre-vote再真选举；n2的票 = quorum 2）。
        core.onElectionTimeout(st, new StepResult()); // → startPreVote（不自增term）
        core.onVoteResponse(
                st,
                NodeId.of("n2"),
                RequestVoteResponse.newBuilder().setTerm(meta.currentTerm()).setVoteGranted(true).setPreVote(true).build(),
                new StepResult()); // pre-vote过半 → 进入真选举（term++，role=CANDIDATE）
        core.onVoteResponse(
                st,
                NodeId.of("n2"),
                RequestVoteResponse.newBuilder().setTerm(meta.currentTerm()).setVoteGranted(true).setPreVote(false).build(),
                new StepResult()); // 真选举得票 → becomeLeader
        assertThat(st.role).isEqualTo(Role.LEADER);

        // 发起ReadIndex：此时只有self ack了新context，尚未确认。
        RaftCore.ReadTicket ticket = core.startRead(st, false, new StepResult());
        assertThat(st.confirmedReadContext).as("尚未确认").isLessThan(ticket.confirmContext());

        // n2回一个【失败】响应（log冲突、回退中），但回显了read_context——必须推进leadership确认。
        core.onAppendEntriesResponse(
                st,
                NodeId.of("n2"),
                AppendEntriesResponse.newBuilder()
                        .setTerm(meta.currentTerm())
                        .setReadContext(ticket.confirmContext())
                        .setSuccess(false)
                        .setConflictIndex(1)
                        .build(),
                0,
                new StepResult());

        assertThat(st.confirmedReadContext)
                .as("回退follower的拒绝响应也确认leadership（否则读会挂起）")
                .isGreaterThanOrEqualTo(ticket.confirmContext());
    }

    private static ClusterConfig cluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        peers.put(NodeId.of("n2"), new Endpoint("127.0.0.1", 7002));
        peers.put(NodeId.of("n3"), new Endpoint("127.0.0.1", 7003));
        return new ClusterConfig(peers);
    }
}
