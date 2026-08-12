package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.common.metrics.SimpleMetrics;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** LSM引擎的flush/compaction计数器与计时器被记录。 */
class LsmMetricsTest {

    @Test
    void recordsFlushAndCompactionMetrics(@TempDir Path dir) {
        SimpleMetrics m = new SimpleMetrics();
        LsmStorageEngine e = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
        e.open(StorageOptions.createAt(dir));
        e.setMetrics(m);
        try {
            ColumnFamilyHandle cf = e.columnFamily("kv-data");
            for (int i = 0; i < 6; i++) {
                e.put(cf, ("k" + i).getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
                e.flush(true); // 6次flush；超过阈值(4)触发全量compaction
            }
            assertThat(m.counterValue("lsm.flush.total")).as("6次flush").isGreaterThanOrEqualTo(6);
            assertThat(m.timerCount("lsm.flush.latency")).isGreaterThanOrEqualTo(6);
            assertThat(m.counterValue("lsm.compaction.total")).as("触发过compaction").isGreaterThanOrEqualTo(1);
            assertThat(m.timerCount("lsm.compaction.latency")).isGreaterThanOrEqualTo(1);
        } finally {
            e.close();
        }
    }
}
