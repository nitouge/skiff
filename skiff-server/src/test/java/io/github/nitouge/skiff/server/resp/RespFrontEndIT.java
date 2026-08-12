package io.github.nitouge.skiff.server.resp;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.rpc.NettyRaftServer;
import io.github.nitouge.skiff.rpc.NettyRaftTransport;
import io.github.nitouge.skiff.statemachine.EngineApplyBatchSink;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 端到端验收：3节点真实集群，每节点挂一个 {@link RespServer}。用裸socket的RESP2客户端（模拟redis-cli/Jedis/Lettuce的线上协议）验证：
 *
 * <ul>
 *   <li>对 <b>leader</b> 端口：PING/ECHO + 完整 KV（SET/GET/DEL/EXISTS/INCR/SETNX/MSET/MGET）均正确，写经
 *       Raft提交后读得到——即RESP前端与状态机一致；
 *   <li>对 <b>follower</b> 端口：写与读都回 {@code -MOVED}（redirect-not-proxy），且MOVED指向leader的RESP端点。
 * </ul>
 */
class RespFrontEndIT {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    private record Member(
            RaftNode raft,
            NettyRaftServer server,
            NettyRaftTransport transport,
            StorageEngine engine,
            RespServer resp) {
    }

    @Test
    void respFrontEndWritesGoThroughRaftAndFollowersRedirect(@TempDir Path base) throws Exception {
        int[] ports = freePorts(6);
        int[] raftPorts = {ports[0], ports[1], ports[2]};
        int[] respPorts = {ports[3], ports[4], ports[5]};
        ClusterConfig cluster = clusterOf(raftPorts);
        Map<NodeId, Endpoint> respEndpoints = respEndpointsOf(respPorts);

        List<Member> members = startCluster(cluster, raftPorts, respPorts, respEndpoints, base);
        try {
            int leader = awaitLeader(respPorts);
            int follower = (leader + 1) % IDS.size();

            // --- leader端口：协议 + KV一致性 ---
            try (RespConn c = RespConn.connect(respPorts[leader])) {
                assertThat(c.call("PING").simple()).isEqualTo("PONG");
                assertThat(c.call("ECHO", "hello").bulkText()).isEqualTo("hello");

                assertThat(c.call("SET", "foo", "bar").simple()).isEqualTo("OK");
                assertThat(c.call("GET", "foo").bulkText()).isEqualTo("bar");
                assertThat(c.call("GET", "missing").bulkText()).isNull(); // nil
                assertThat(c.call("EXISTS", "foo", "missing").integer()).isEqualTo(1L);

                assertThat(c.call("INCR", "counter").integer()).isEqualTo(1L);
                assertThat(c.call("INCR", "counter").integer()).isEqualTo(2L);

                assertThat(c.call("SETNX", "foo", "other").integer()).isEqualTo(0L); // 已存在
                assertThat(c.call("SETNX", "fresh", "v").integer()).isEqualTo(1L);

                assertThat(c.call("DEL", "foo").integer()).isEqualTo(1L);
                assertThat(c.call("GET", "foo").bulkText()).isNull();

                assertThat(c.call("MSET", "a", "1", "b", "2").simple()).isEqualTo("OK");
                Reply mget = c.call("MGET", "a", "b", "zzz");
                assertThat(mget.array()).hasSize(3);
                assertThat(mget.array().get(0).bulkText()).isEqualTo("1");
                assertThat(mget.array().get(1).bulkText()).isEqualTo("2");
                assertThat(mget.array().get(2).bulkText()).isNull(); // 缺失 → nil

                // 回归（review确认bug）：对非整数值INCR时状态机apply抛错——必须只失败这一条命令、
                // 绝不能卡死apply循环。错误后节点仍能正常SET/GET（lastApplied已推进）。
                assertThat(c.call("SET", "str", "hello").simple()).isEqualTo("OK");
                assertThat(c.call("INCR", "str").error()).contains("not an integer");
                assertThat(c.call("SET", "after", "ok").simple()).isEqualTo("OK");
                assertThat(c.call("GET", "after").bulkText()).isEqualTo("ok");
            }

            // --- follower端口：写与读都重定向到leader ---
            String leaderEndpoint = "127.0.0.1:" + respPorts[leader];
            try (RespConn c = RespConn.connect(respPorts[follower])) {
                Reply write = c.call("SET", "x", "y");
                assertThat(write.error()).startsWith("MOVED").endsWith(leaderEndpoint);
                Reply read = c.call("GET", "foo");
                assertThat(read.error()).startsWith("MOVED").endsWith(leaderEndpoint);
            }
        } finally {
            stopCluster(members);
        }
    }

    // --- cluster wiring -------------------------------------------------------

    private static List<Member> startCluster(
            ClusterConfig cluster,
            int[] raftPorts,
            int[] respPorts,
            Map<NodeId, Endpoint> respEndpoints,
            Path base) {

        List<Member> members = new ArrayList<>();
        for (int i = 0; i < IDS.size(); i++) {
            NodeId id = NodeId.of(IDS.get(i));
            StorageEngine engine = new RocksDbStorageEngine();
            engine.open(StorageOptions.createAt(base.resolve(id.value())));
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            StorageRaftLog log = new StorageRaftLog(engine, meta);
            KvStateMachine sm = new KvStateMachine(engine);
            NettyRaftTransport transport = new NettyRaftTransport(id, cluster);
            RaftNode node = new RaftNode(
                    id,
                    cluster,
                    log,
                    meta,
                    sm,
                    transport,
                    new SingleThreadRaftScheduler(id.value()),
                    SystemClock.INSTANCE,
                    RaftTiming.defaults(),
                    100L + i,
                    new EngineApplyBatchSink(engine)
            );
            NettyRaftServer server = new NettyRaftServer(raftPorts[i], node);
            RespServer resp = new RespServer(respPorts[i], node, sm, respEndpoints);
            members.add(new Member(node, server, transport, engine, resp));
        }
        for (Member m : members) {
            m.server().start();
            m.resp().start();
        }
        for (Member m : members) {
            m.raft().start();
        }
        return members;
    }

    private static void stopCluster(List<Member> members) {
        for (Member m : members) {
            m.raft().stop();
            m.resp().close();
            m.server().close();
            m.transport().close();
            m.engine().close();
        }
    }

    /** 轮询每个节点的RESP INFO，返回首个自报 {@code role:leader} 的节点下标。 */
    private static int awaitLeader(int[] respPorts) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (int i = 0; i < respPorts.length; i++) {
                try (RespConn c = RespConn.connect(respPorts[i])) {
                    String info = c.call("INFO").bulkText();
                    if (info != null && info.contains("role:leader")) {
                        return i;
                    }
                } catch (IOException ignore) {
                    // 节点尚未就绪——继续轮询
                }
            }
            Thread.sleep(150);
        }
        throw new AssertionError("no leader elected within timeout");
    }

    private static ClusterConfig clusterOf(int[] raftPorts) {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        for (int i = 0; i < IDS.size(); i++) {
            peers.put(NodeId.of(IDS.get(i)), new Endpoint("127.0.0.1", raftPorts[i]));
        }
        return new ClusterConfig(peers);
    }

    private static Map<NodeId, Endpoint> respEndpointsOf(int[] respPorts) {
        Map<NodeId, Endpoint> m = new LinkedHashMap<>();
        for (int i = 0; i < IDS.size(); i++) {
            m.put(NodeId.of(IDS.get(i)), new Endpoint("127.0.0.1", respPorts[i]));
        }
        return m;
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

    // --- 裸socket的RESP2测试客户端 ----------------------------------------

    /** 一次RESP回复：tag区分+简单串/-错误/:整数/$批量串/*数组。 */
    private record Reply(char tag, String line, Long integer, byte[] bulk, List<Reply> array) {
        String simple() {
            return line;
        }

        String error() {
            return line;
        }

        String bulkText() {
            return bulk == null ? null : new String(bulk, StandardCharsets.UTF_8);
        }
    }

    private static final class RespConn implements AutoCloseable {
        private final Socket socket;
        private final OutputStream out;
        private final DataInputStream in;

        private RespConn(Socket socket) throws IOException {
            this.socket = socket;
            this.out = socket.getOutputStream();
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        }

        static RespConn connect(int port) throws IOException {
            Socket s = new Socket("127.0.0.1", port);
            s.setSoTimeout(15_000);
            return new RespConn(s);
        }

        Reply call(String... args) throws IOException {
            StringBuilder sb = new StringBuilder();
            sb.append('*').append(args.length).append("\r\n");
            for (String a : args) {
                byte[] ab = a.getBytes(StandardCharsets.UTF_8);
                sb.append('$').append(ab.length).append("\r\n").append(a).append("\r\n");
            }
            out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            return read();
        }

        private Reply read() throws IOException {
            int tag = in.readByte();
            switch (tag) {
                case '+':
                case '-':
                    return new Reply((char) tag, readLine(), null, null, null);
                case ':':
                    return new Reply(':', null, Long.parseLong(readLine()), null, null);
                case '$': {
                    int len = Integer.parseInt(readLine());
                    if (len < 0) {
                        return new Reply('$', null, null, null, null);
                    }
                    byte[] data = new byte[len];
                    in.readFully(data);
                    in.readByte(); // \r
                    in.readByte(); // \n
                    return new Reply('$', null, null, data, null);
                }
                case '*': {
                    int n = Integer.parseInt(readLine());
                    if (n < 0) {
                        return new Reply('*', null, null, null, null);
                    }
                    List<Reply> items = new ArrayList<>(n);
                    for (int i = 0; i < n; i++) {
                        items.add(read());
                    }
                    return new Reply('*', null, null, null, items);
                }
                default:
                    throw new IOException("unexpected RESP tag: " + (char) tag);
            }
        }

        private String readLine() throws IOException {
            StringBuilder sb = new StringBuilder();
            int c;
            while ((c = in.read()) != -1) {
                if (c == '\r') {
                    in.read(); // consume \n
                    break;
                }
                sb.append((char) c);
            }
            return sb.toString();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
