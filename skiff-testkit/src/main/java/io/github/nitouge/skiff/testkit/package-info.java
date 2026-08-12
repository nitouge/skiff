/**
 * 共享的线性一致性 (linearizability) 基础设施）：Porcupine/Wing-Gong-Lowe风格的
 * {@link io.github.nitouge.skiff.testkit.LinearizabilityChecker}（含可插拔 {@code Model} SPI）。
 * 供skiff-raft测试和skiff-it使用。
 *
 * <p>（确定性sim、{@code RaftStateDumper}、带种子的故障调度等辅助工具实际位于
 * {@code skiff-raft/src/test/.../sim}，而非本模块。）
 */
package io.github.nitouge.skiff.testkit;
