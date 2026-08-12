package io.github.nitouge.skiff.storage.lsm;

/**
 * 一条待应用的变更（LSM内部表示），不可变值对象。{@code seq} 为全局递增序号（决定多版本新旧）。
 * PUT：{@code a}=storageKey、{@code b}=value；DELETE：{@code a}=storageKey、{@code b}=null；
 * RANGE_DELETE：{@code a}=begin storageKey、{@code b}=end storageKey（半开区间）。
 */
record LsmMutation(byte type, long seq, byte[] a, byte[] b) {

    static final byte PUT = 1;
    static final byte DELETE = 2;
    static final byte RANGE_DELETE = 3;

    static LsmMutation put(long seq, byte[] storageKey, byte[] value) {
        return new LsmMutation(PUT, seq, storageKey, value);
    }

    static LsmMutation delete(long seq, byte[] storageKey) {
        return new LsmMutation(DELETE, seq, storageKey, null);
    }

    static LsmMutation rangeDelete(long seq, byte[] begin, byte[] end) {
        return new LsmMutation(RANGE_DELETE, seq, begin, end);
    }
}
