package io.github.nitouge.skiff.storage.lsm;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * 目录级fsync助手（崩溃一致性）。在POSIX 上，{@code fsync(file)} 只持久化文件<b>内容</b>，并不持久化其
 * <b>目录项</b>（rename/create/unlink）；因此“写临时文件+fsync内容+原子rename”后，若不再fsync父目录，掉电时
 * 这次rename可能丢失——而本引擎的WAL截断（对已存在inode的setLength+fsync）<b>是</b>持久的，二者持久性顺序
 * 会与操作顺序相左，导致已ack的写丢失。故每次原子rename后都fsync父目录，使新目录状态在WAL重置前先持久。
 *
 * <p>Windows/NTFS不支持把目录当作channel打开/force——此处<b>尽力而为</b>（捕获并忽略），该平台的持久性依赖
 * WAL + 有序元数据；引擎对WAL重置严格排在MANIFEST持久之后，故Windows上语义仍安全。
 */
final class Fsync {

    private Fsync() {
    }

    static void syncDir(Path dir) {
        if (dir == null) {
            return;
        }
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true); // POSIX：持久化该目录的目录项变更（rename/create/unlink）
        } catch (IOException | UnsupportedOperationException e) {
            // 尽力而为：Windows等平台不支持目录fsync。不让操作失败（见类注释的持久性论证）。
        }
    }
}
