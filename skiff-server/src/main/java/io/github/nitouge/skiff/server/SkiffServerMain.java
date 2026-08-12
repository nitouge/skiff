package io.github.nitouge.skiff.server;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * 从一个properties文件引导启动单个Skiff节点，并持续运行直到被中断。
 *
 * <pre>./gradlew :skiff-server:run --args="config/n1.properties"</pre>
 */
public final class SkiffServerMain {

    private static final Logger log = LoggerFactory.getLogger(SkiffServerMain.class);

    private SkiffServerMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length != 1) {
            System.err.println("usage: SkiffServerMain <config.properties>");
            System.exit(2);
            return;
        }
        NodeConfig config = NodeConfig.load(Path.of(args[0]));
        SkiffNode node = new SkiffNode(config);

        // 主线程在await()上停泊；Ctrl+C/SIGTERM触发的shutdown hook负责优雅停机并放行。
        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    log.info("shutdown signal received");
                                    node.stop();
                                    shutdown.countDown();
                                },
                                "skiff-shutdown"
                        )
                );

        node.start();
        log.info("node {} up; press Ctrl+C to stop", node.id());
        shutdown.await();
    }
}
