package io.github.nitouge.skiff.storage.rocksdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** 冒烟测试：确认rocksdbjni的原生库能在本机（Windows）加载并完成基本读写。 */
class RocksDbSmokeTest {

    @Test
    void loadsNativeLibraryAndRoundTrips(@TempDir Path dir) throws Exception {
        RocksDB.loadLibrary();
        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB db = RocksDB.open(options, dir.resolve("db").toString())) {
            db.put("k".getBytes(), "v".getBytes());
            assertThat(db.get("k".getBytes())).asString().isEqualTo("v");
        }
    }
}
