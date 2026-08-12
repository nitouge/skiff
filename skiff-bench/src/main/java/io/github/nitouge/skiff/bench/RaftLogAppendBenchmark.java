package io.github.nitouge.skiff.bench;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Raft复制热路径——{@link StorageRaftLog#appendEntries}（一个synced WriteBatch）的延迟分位，在RocksDB vs 自研LSM上对比。
 * 引擎无关适配器在两引擎上行为相同，这里量化其性能差异。
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class RaftLogAppendBenchmark {

    @Param({"rocksdb", "lsm"})
    public String engineName;

    private StorageEngine engine;
    private StorageRaftLog log;
    private Path dir;

    // 下一个待追加的日志index：{@link StorageRaftLog#appendEntries} 要求index连续递增，
    // 故每次调用都自增，否则会抛non-contiguous append。
    private long index = 1;

    // 固定100B的随机payload，所有entry共用——隔离append路径开销，避免每次构造data干扰测量。
    private ByteString data;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        dir = Files.createTempDirectory("skiff-log-bench-" + engineName + "-");
        StorageEngineFactory factory =
                ServiceLoader.load(StorageEngineFactory.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(f -> f.name().equals(engineName))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException("no engine: " + engineName));
        engine = factory.create(StorageOptions.createAt(dir));
        log = new StorageRaftLog(engine, new StorageRaftMeta(engine));
        byte[] bytes = new byte[100];
        ThreadLocalRandom.current().nextBytes(bytes);
        data = ByteString.copyFrom(bytes);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        engine.close();
        if (Files.exists(dir)) {
            try (var paths = Files.walk(dir)) {
                paths.sorted(Comparator.reverseOrder())
                        .forEach(
                                p -> {
                                    try {
                                        Files.deleteIfExists(p);
                                    } catch (IOException ignore) {
                                        // best-effort
                                    }
                                });
            }
        }
    }

    @Benchmark
    public void appendOne() {
        // 单entry追加 = 一个synced WriteBatch；term固定为1（不影响落盘开销，仅取唯一递增index）。
        long i = index++;
        log.appendEntries(List.of(
                LogEntry.newBuilder()
                        .setTerm(1)
                        .setIndex(i)
                        .setType(EntryType.DATA)
                        .setData(data)
                        .build())
        );
    }
}
