package io.github.nitouge.skiff.rpc;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.RaftTransport;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 故障语义单测（确定性：drop=1/dup=1阈值不依赖具体随机数）{@link FaultyTransport}
 */
class FaultyTransportTest {

    /** 记录被调用次数、对每次调用返回一个已完成future的桩transport。 */
    private static final class CountingTransport implements RaftTransport {
        final AtomicInteger appendCalls = new AtomicInteger();
        final AtomicInteger timeoutNowCalls = new AtomicInteger();

        @Override
        public CompletableFuture<RequestVoteResponse> requestVote(NodeId t, RequestVoteRequest r, Duration to) {
            return CompletableFuture.completedFuture(RequestVoteResponse.getDefaultInstance());
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(NodeId t, AppendEntriesRequest r, Duration to) {
            appendCalls.incrementAndGet();
            return CompletableFuture.completedFuture(AppendEntriesResponse.newBuilder().setSuccess(true).build());
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> installSnapshot(NodeId t, InstallSnapshotRequest r, Duration to) {
            return CompletableFuture.completedFuture(InstallSnapshotResponse.getDefaultInstance());
        }

        @Override
        public void sendTimeoutNow(NodeId t, TimeoutNowRequest r) {
            timeoutNowCalls.incrementAndGet();
        }

        @Override
        public void close() {
        }
    }

    private static final NodeId PEER = NodeId.of("n2");
    private static final AppendEntriesRequest AE = AppendEntriesRequest.getDefaultInstance();

    @Test
    void passesThroughWhenNoFaults() {
        CountingTransport delegate = new CountingTransport();
        FaultyTransport faulty = new FaultyTransport(delegate, 1L, FaultyTransport.Faults.NONE);

        CompletableFuture<AppendEntriesResponse> f = faulty.appendEntries(PEER, AE, Duration.ofSeconds(1));

        assertThat(f).isCompleted();
        assertThat(f.join().getSuccess()).isTrue();
        assertThat(delegate.appendCalls).hasValue(1);
    }

    @Test
    void dropMeansNeverDeliveredAndFutureNeverCompletes() {
        CountingTransport delegate = new CountingTransport();
        FaultyTransport faulty = new FaultyTransport(delegate, 1L, new FaultyTransport.Faults(1.0, 0, 0));

        CompletableFuture<AppendEntriesResponse> f = faulty.appendEntries(PEER, AE, Duration.ofSeconds(1));

        assertThat(f).as("丢弃：future永不完成").isNotDone();
        assertThat(delegate.appendCalls).as("丢弃：delegate不被调用").hasValue(0);
    }

    @Test
    void duplicateDeliversTwiceButCallerSeesOneFuture() {
        CountingTransport delegate = new CountingTransport();
        FaultyTransport faulty = new FaultyTransport(delegate, 1L, new FaultyTransport.Faults(0, 1.0, 0));

        CompletableFuture<AppendEntriesResponse> f = faulty.appendEntries(PEER, AE, Duration.ofSeconds(1));

        assertThat(f).isCompleted();
        assertThat(delegate.appendCalls).as("重复：delegate被调用两次").hasValue(2);
    }

    @Test
    void timeoutNowIsDroppableAndDuplicable() {
        CountingTransport dropDelegate = new CountingTransport();
        new FaultyTransport(dropDelegate, 1L, new FaultyTransport.Faults(1.0, 0, 0))
                .sendTimeoutNow(PEER, TimeoutNowRequest.getDefaultInstance());
        assertThat(dropDelegate.timeoutNowCalls).as("丢弃TimeoutNow").hasValue(0);

        CountingTransport dupDelegate = new CountingTransport();
        new FaultyTransport(dupDelegate, 1L, new FaultyTransport.Faults(0, 1.0, 0))
                .sendTimeoutNow(PEER, TimeoutNowRequest.getDefaultInstance());
        assertThat(dupDelegate.timeoutNowCalls).as("重复TimeoutNow").hasValue(2);
    }
}
