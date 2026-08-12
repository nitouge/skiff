package io.github.nitouge.skiff.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 测试 {@link SkiffClient} 的构造工厂。
 *
 * <p>验证 {@link SkiffClient#fromProperties} 和 {@link SkiffClient#connect} 能从配置正确解析集群、不抛异常、可关闭。
 * 不涉及网络（无服务端），构造后立即关闭。真实收发由 {@code KvClusterClientIT} 覆盖。
 */
class SkiffClientFactoryTest {

    private static final String PEERS = "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003";

    @Test
    void connectParsesPeersSpec() {
        try (SkiffClient client = SkiffClient.connect(PEERS)) {
            assertThat(client).isNotNull(); // 构造成功即证明peers被正确解析
        }
    }

    @Test
    void connectRejectsMalformedSpec() {
        assertThatThrownBy(() -> SkiffClient.connect("no-equals-sign"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fromPropertiesReadsSinglePeer(@TempDir Path dir) throws Exception {
        Path cfg = dir.resolve("single.properties");
        Files.writeString(cfg,
                """
                        node.id=n1
                        node.respPort=6380
                        node.storageEngine=lsm
                        cluster.peers=n1=127.0.0.1:7001
                        """);
        try (SkiffClient client = SkiffClient.fromProperties(cfg)) {
            assertThat(client).isNotNull();
        }
    }

    @Test
    void fromPropertiesReadsClusterPeers(@TempDir Path dir) throws Exception {
        Path cfg = dir.resolve("n1.properties");
        Files.writeString(cfg,
                "node.id=n1\n"
                        + "node.respPort=6380\n"
                        + "node.storageEngine=lsm\n"
                        + "cluster.peers=" + PEERS + "\n");
        try (SkiffClient client = SkiffClient.fromProperties(cfg)) {
            assertThat(client).isNotNull();
        }
    }

    @Test
    void fromPropertiesFailsWhenClusterPeersMissing(@TempDir Path dir) throws Exception {
        Path cfg = dir.resolve("bad.properties");
        Files.writeString(cfg, "node.id=n1\nnode.respPort=6380\n"); // 无cluster.peers
        assertThatThrownBy(() -> SkiffClient.fromProperties(cfg))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.peers");
    }

    @Test
    void fromPropertiesFailsWhenFileMissing(@TempDir Path dir) {
        assertThatThrownBy(() -> SkiffClient.fromProperties(dir.resolve("nonexistent.properties")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
