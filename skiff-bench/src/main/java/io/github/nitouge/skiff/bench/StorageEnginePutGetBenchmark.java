package io.github.nitouge.skiff.bench;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageOptions;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.ServiceLoader;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 在<b>两种存储引擎</b>（RocksDB、自研LSM）上对比synced put与get的<b>延迟分位</b>（p50/p99…）。引擎经
 * {@link StorageEngineFactory} 按名选择（{@code @Param} 翻转），正是配置翻转的现实意义。SampleTime模式
 * 直接给出分位数。写为 {@code sync=true}（两引擎都fsync），故put延迟主要由磁盘同步主导——这正是公平的对比。
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class StorageEnginePutGetBenchmark {

    @Param({"rocksdb", "lsm"})
    public String engineName;

    private static final int PREPOPULATE = 5_000;
    private static final int VALUE_BYTES = 100;

    private StorageEngine engine;
    private Path dir;
    private ColumnFamilyHandle cf;
    private byte[] value;
    private long putCounter = PREPOPULATE;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        dir = Files.createTempDirectory("skiff-bench-" + engineName + "-");
        StorageEngineFactory factory =
                ServiceLoader.load(StorageEngineFactory.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(f -> f.name().equals(engineName))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException("no engine: " + engineName));
        engine = factory.create(StorageOptions.createAt(dir));
        cf = engine.columnFamily("kv-data");
        value = new byte[VALUE_BYTES];
        ThreadLocalRandom.current().nextBytes(value);
        for (long i = 0; i < PREPOPULATE; i++) {
            engine.put(cf, key(i), value);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        engine.close();
        deleteRecursively(dir);
    }

    @Benchmark
    public void put() {
        engine.put(cf, key(putCounter++), value); // 不同key的synced写
    }

    @Benchmark
    public byte[] get() {
        long i = ThreadLocalRandom.current().nextLong(PREPOPULATE);
        return engine.get(cf, key(i)); // 随机命中读
    }

    private static byte[] key(long i) {
        return ByteBuffer.allocate(16).putLong(0xC0FFEE).putLong(i).array();
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (var paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder())
                    .forEach(
                            p -> {
                                try {
                                    Files.deleteIfExists(p);
                                } catch (IOException ignore) {
                                    // best-effort清理
                                }
                            });
        }
    }
}
