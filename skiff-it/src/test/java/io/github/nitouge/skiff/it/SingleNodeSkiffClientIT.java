package io.github.nitouge.skiff.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import io.github.nitouge.skiff.client.SkiffClient;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.rpc.NettyRaftServer;
import io.github.nitouge.skiff.rpc.NettyRaftTransport;
import io.github.nitouge.skiff.server.NodeConfig;
import io.github.nitouge.skiff.statemachine.EngineApplyBatchSink;
import io.github.nitouge.skiff.statemachine.KvCommandService;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 端到端验收：<b>单节点</b>真实TCP + {@link SkiffClient} 的公共接口（{@code set/get/delete}）。
 *
 * <p>覆盖 {@link SkiffClient#fromProperties(Path)} 入口的端到端路径——确保从一份真实
 * {@code config/single.properties}（即 {@code cluster.peers=n1=127.0.0.1:7001}）起步的client
 * 能正确连入、找到唯一的leader、写入读出，并能在重启后保留已提交的KV。
 *
 * <p>与 {@link KvClusterClientIT} 的区别：本测试只启1个节点（quorum=1，立即自选为leader，无需重定向），
 * 因此client的首个请求必中、不走redirect-not-proxy路径——这条leader-cache路径的重定向覆盖仍由3节点IT负责。
 */
class SingleNodeSkiffClientIT {

    /**
     * 完整生命周期：开单节点 → fromProperties读 single.properties构造client → set/get/delete → 关client
     * → 关server → 整个节点从同一目录重启 → 再开client验证持久化。
     */
    @Test
    void clientSetGetDeleteAndSurvivesRestart(@TempDir Path tmp) throws Exception {
        int raftPort = freePort();
        Path dataDir = tmp.resolve("data");
        Files.createDirectories(dataDir);

        // 把单节点配置写到tempDir下的single.properties——保留source of truth
        // （用户用SkiffClient.fromProperties(Path)只需要一份properties文件，这里虚拟出来一份）。
        Path props = writeSingleProperties(tmp, "n1", "127.0.0.1", raftPort);

        // ---- 生命周期1：单节点起来 + client走set/get/delete
        Member member = startSingleNode(props, dataDir);
        try (SkiffClient client = SkiffClient.fromProperties(props)) {
            client.set(b("k1"), b("v1")).get(15, TimeUnit.SECONDS);
            assertThat(get(client, "k1")).as("set后能读出").contains("v1");

            client.delete(b("k1")).get(15, TimeUnit.SECONDS);
            assertThat(client.get(b("k1")).get(15, TimeUnit.SECONDS))
                    .as("delete后读不到")
                    .isEmpty();

            // 重新写一个key，让它在close+重启后留下来
            client.set(b("persisted"), b("survives-restart")).get(15, TimeUnit.SECONDS);
        } finally {
            stopSingleNode(member);
        }

        // ---- 生命周期2：从同目录重启节点、再开client，验证持久化
        Member restarted = startSingleNode(props, dataDir);
        try (SkiffClient client = SkiffClient.fromProperties(props)) {
            assertThat(get(client, "persisted"))
                    .as("已提交KV在节点重启后仍可读出")
                    .contains("survives-restart");
        } finally {
            stopSingleNode(restarted);
        }
    }

    // --- wiring helpers (mirror KvClusterClientIT风格，但单节点) -------------

    private record Member(RaftNode raft, NettyRaftServer server, NettyRaftTransport transport, StorageEngine engine) {}

    private static Member startSingleNode(Path propertiesFile, Path dataDir) throws IOException {
        NodeConfig cfg = NodeConfig.load(propertiesFile);
        NodeId self = cfg.selfId();
        ClusterConfig cluster = cfg.cluster();
        Endpoint selfEndpoint = cluster.endpointOf(self);
        int port = selfEndpoint.port();

        // 本IT仅覆盖rocksdb路径（依赖native，与KvClusterClientIT一致）。LSM端到端覆盖
        // 由skiff-storage-lsm自己的测试负责；这里只为fromProperties入口提供最小端到端验收。
        StorageEngine engine = new RocksDbStorageEngine();
        engine.open(StorageOptions.createAt(dataDir));

        StorageRaftMeta meta = new StorageRaftMeta(engine);
        StorageRaftLog log = new StorageRaftLog(engine, meta);
        KvStateMachine sm = new KvStateMachine(engine);
        NettyRaftTransport transport = new NettyRaftTransport(self, cluster);
        RaftNode node = new RaftNode(
                self, cluster, log, meta, sm, transport,
                new SingleThreadRaftScheduler(self.value()),
                SystemClock.INSTANCE,
                RaftTiming.defaults(),
                self.value().hashCode(),
                new EngineApplyBatchSink(engine));
        NettyRaftServer server = new NettyRaftServer(port, node, new KvCommandService(node, sm));

        server.start(); // 先绑端口
        node.start();   // 再启动共识
        return new Member(node, server, transport, engine);
    }

    private static void stopSingleNode(Member m) {
        m.raft().stop();
        m.server().close();
        m.transport().close();
        m.engine().close();
    }

    /** 写一份与config/single.properties相同结构的properties到tempDir，单节点、quorum=1、自选。 */
    private static Path writeSingleProperties(Path tmp, String nodeId, String host, int raftPort) throws IOException {
        Path p = tmp.resolve("single.properties");
        String content =
                "node.id=" + nodeId + "\n"
                        + "node.dataDir=" + tmp.resolve("data").toString().replace('\\', '/') + "\n"
                        + "node.respPort=6380\n"
                        + "node.storageEngine=rocksdb\n"
                        + "cluster.peers=" + nodeId + "=" + host + ":" + raftPort + "\n";
        Files.writeString(p, content);
        return p;
    }

    private static Optional<String> get(SkiffClient client, String key) throws Exception {
        return client.get(b(key)).get(15, TimeUnit.SECONDS).map(SingleNodeSkiffClientIT::str);
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    // Note: properties → ClusterConfig解析已下沉到skiff-common.ClusterConfig.parsePeerMap，
    // 这里直接复用NodeConfig.load(...) (skiff-server)，所以测试不重复实现解析逻辑。
}
