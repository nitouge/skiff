package io.github.nitouge.skiff.rpc;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 3节点经Netty传输选出leader（真实TCP，loopback），{@code SET k v} 在TCP上完成复制 +提交，
 * 所有节点状态机收敛——验证传输抽象（sim与Netty之上的Raft行为一致）。
 *
 * <p>生产线程模型（{@link SingleThreadRaftScheduler} 真实线程 + 真实时钟），故以带超时的轮询驱动；
 * 状态读取经 {@link RaftNode#onLoop} 在调度线程上取一致快照。
 */
class NettyClusterIntegrationTest {

    private record Member(RaftNode raft, NettyRaftServer server, NettyRaftTransport transport) {
    }

    @Test
    void electsLeaderAndReplicatesOverTcp() throws Exception {
        int[] ports = freePorts(3);
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        for (int i = 0; i < 3; i++) {
            peers.put(NodeId.of("n" + (i + 1)), new Endpoint("127.0.0.1", ports[i]));
        }
        ClusterConfig cluster = new ClusterConfig(peers);

        List<Member> members = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            NodeId id = NodeId.of("n" + (i + 1));
            NettyRaftTransport transport = new NettyRaftTransport(id, cluster);
            InMemoryRaftMeta meta = new InMemoryRaftMeta();
            RaftNode raft =
                    new RaftNode(
                            id,
                            cluster,
                            new InMemoryRaftLog(meta),
                            meta,
                            new InMemoryKvStateMachine(),
                            transport,
                            new SingleThreadRaftScheduler(id.value()),
                            SystemClock.INSTANCE,
                            RaftTiming.defaults(),
                            100L + i);
            members.add(new Member(raft, new NettyRaftServer(ports[i], raft), transport));
        }

        try {
            for (Member m : members) {
                m.server().start();
            }
            for (Member m : members) {
                m.raft().start();
            }

            assertThat(awaitLeader(members, Duration.ofSeconds(15))).as("选出一个 leader").isTrue();

            proposeWithRetry(members, set("k", "v"), Duration.ofSeconds(10));
            awaitConverged(members, "k=v", Duration.ofSeconds(15));
        } finally {
            for (Member m : members) {
                m.raft().stop();
                m.server().close();
                m.transport().close();
            }
        }
    }

    // --- driving helpers ------------------------------------------------------

    private static boolean awaitLeader(List<Member> members, Duration timeout) throws Exception {
        return await(timeout, () -> findLeader(members) != null);
    }

    private static RaftNode findLeader(List<Member> members) throws Exception {
        for (Member m : members) {
            if (m.raft().onLoop(() -> m.raft().role()).get(2, TimeUnit.SECONDS) == Role.LEADER) {
                return m.raft();
            }
        }
        return null;
    }

    private static void proposeWithRetry(List<Member> members, byte[] command, Duration timeout) throws Exception {
        boolean ok = await(timeout,
                () -> {
                    RaftNode leader = findLeader(members);
                    if (leader == null) {
                        return false;
                    }
                    try {
                        leader.propose(command).get(3, TimeUnit.SECONDS);
                        return true;
                    } catch (ExecutionException e) {
                        if (e.getCause() instanceof NotLeaderException) {
                            return false; // leader刚变更，重试
                        }
                        throw new RuntimeException(e);
                    }
                });
        assertThat(ok).as("propose在某个leader上提交成功").isTrue();
    }

    private static void awaitConverged(List<Member> members, String expected, Duration timeout) throws Exception {
        boolean converged = await(timeout,
                () -> {
                    for (Member m : members) {
                        String digest = m.raft()
                                        .onLoop(() -> ((InMemoryKvStateMachine) m.raft().stateMachine()).digest())
                                        .get(2, TimeUnit.SECONDS);
                        if (!digest.contains(expected)) {
                            return false;
                        }
                    }
                    return true;
                });
        assertThat(converged).as("所有节点状态机收敛到 " + expected).isTrue();
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static boolean await(Duration timeout, Condition condition) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.test()) {
                return true;
            }
            Thread.sleep(50);
        }
        return condition.test();
    }

    private static int[] freePorts(int n) throws IOException {
        ServerSocket[] sockets = new ServerSocket[n];
        int[] ports = new int[n];
        for (int i = 0; i < n; i++) {
            sockets[i] = new ServerSocket(0);
            ports[i] = sockets[i].getLocalPort();
        }
        for (ServerSocket s : sockets) {
            s.close();
        }
        return ports;
    }

    private static byte[] set(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }
}
