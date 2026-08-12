/**
 * skiff-wire: 传输线缆格式（Wire format）—— Netty编解码器与帧常量。
 *
 * <p>本模块的<b>唯一</b>职责：把 {@link io.github.nitouge.skiff.proto.gen.SkiffEnvelope} 与
 * {@link io.netty.buffer.ByteBuf} 互相翻译，以及定义帧格式常量（长度前缀 + 长度上限）。
 * 不解析 {@code payload}（opaque字节，留给上层handler），
 * 不做路由决定（路由由envelope头的 {@link io.github.nitouge.skiff.proto.gen.MsgType} 决定，留给业务层）。
 *
 * <p>依赖：{@code skiff-proto}（{@link io.github.nitouge.skiff.proto.gen.SkiffEnvelope}）+ Netty。
 * 刻意不依赖 {@code skiff-raft}/{@code skiff-common}，保持Wire层零业务语义，使server与client能对称地共享这些编解码器，不形成反向依赖。
 *
 * @see io.github.nitouge.skiff.wire.EnvelopeEncoder
 * @see io.github.nitouge.skiff.wire.EnvelopeDecoder
 * @see io.github.nitouge.skiff.wire.RpcConstants
 */
package io.github.nitouge.skiff.wire;
