package io.github.nitouge.skiff.raft.core;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.ConfigurationEntry;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.Peer;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.storage.raft.RaftLogStorage;
import io.github.nitouge.skiff.storage.raft.RaftMetaStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Raft决策核心——纯逻辑：不创建线程、不做网络I/O、不读真实时钟。它在调用方持有、单线程独占的 {@link RaftState} 上做状态转换，
 * 把需要副作用的部分（发送RPC、设置计时器）以 {@link StepResult} 形式返回给 {@link RaftNode} 执行；
 * 持久化（term/vote、log append）经注入的 {@link RaftLogStorage} / {@link RaftMetaStorage} 完成（内存实现/fsync）。
 * 这一拆分让共识逻辑可被隔离、确定性地单元测试。
 *
 * <p>在传入的 {@link RaftState} 上原地变更（而非返回新的不可变state）；因状态由单线程独占，不影响确定性。
 * 实现单节点必经路径 + RequestVote的授票/计票；follower侧AppendEntries复制。
 */
public final class RaftCore {

    private static final Logger log = LoggerFactory.getLogger(RaftCore.class);

    /**
     * 单条AppendEntries携带的entry字节预算。远低于传输层64MiB帧上限（{@code RpcConstants.MAX_FRAME_BYTES}，
     * 此处不引用以保持raft不依赖rpc模块），留足envelope/RPC开销。<b>始终至少携带一条</b>以保证复制进度——否则
     * 一个未压缩的大backlog会被打包成单帧，超限即被 {@code LengthFieldBasedFrameDecoder} 拒收、连接关闭、leader的
     * nextIndex永不前进 → 复制永久卡死。落后/新加入的follower经多轮增量追平（每次成功推进nextIndex）。
     */
    private static final long MAX_APPEND_BATCH_BYTES = 8L * 1024 * 1024;

    /** 单条AppendEntries携带的最大entry条数（与字节预算共同封顶，避免巨量小entry撑爆单帧）。 */
    private static final int MAX_APPEND_BATCH_ENTRIES = 1024;

    /** 本节点身份标识（选举判定、日志归属）。 */
    private final NodeId self;

    /**
     * Bootstrap（初始）成员配置peer集合，现在退化为”log中尚无CONFIG entry时的种子配置”（index 0）。
     * 生效配置在 {@link RaftState#config}，每次{@link #start}/log尾部变化时由log重算。
     */
    private final Configuration bootstrapConfig;

    /** Raft日志存储：append/truncate/按index读取entry，共识核心据此判定复制进度和commit推进。 */
    private final RaftLogStorage logStorage;

    /** 持久化元数据（currentTerm/votedFor）：投票安全的关键——授票前必须持久化，防止重启后重复投票。 */
    private final RaftMetaStorage meta;

    /** Raft计时参数：心跳间隔、选举超时区间，决定leader心跳频率和follower超时后发起选举的时机。 */
    private final RaftTiming timing;

    /** 随机数生成器（选举超时随机化）；由外部注入seed保证sim下确定性。 */
    private final Random random;

    /**
     * peer endpoint目录（运行时成员变更）：NodeId → host:port，从bootstrap {@link ClusterConfig} 播种，
     * 并在收到/追加携带endpoint的 {@code CONFIG} entry时学习扩充。{@link RaftNode} 据此把传输层peer表更新到
     * 当前配置（{@code RaftTransport.updatePeers}），从而能路由到运行时新增的节点。sim不依赖它（SimTransport进程内路由）。
     */
    private final Map<NodeId, Endpoint> knownEndpoints = new LinkedHashMap<>();

    public RaftCore(
            NodeId self,
            ClusterConfig cluster,
            RaftLogStorage logStorage,
            RaftMetaStorage meta,
            RaftTiming timing,
            Random random) {
        this(self, new Configuration(cluster.nodeIds(), 0L), cluster.peers(), logStorage, meta, timing, random);
    }

    /**
     * 显式bootstrap配置 + endpoint目录。运行时<b>加入</b>集群的新节点用 {@link Configuration#EMPTY} 作bootstrap
     * （不是任何人的voter → 绝不竞选），待收到committed配置才成为voter；其endpoint目录仅含自身，其余从配置学得。
     */
    public RaftCore(
            NodeId self,
            Configuration bootstrapConfig,
            Map<NodeId, Endpoint> bootstrapEndpoints,
            RaftLogStorage logStorage,
            RaftMetaStorage meta,
            RaftTiming timing,
            Random random) {
        this.self = self;
        this.bootstrapConfig = bootstrapConfig;
        this.logStorage = logStorage;
        this.meta = meta;
        this.timing = timing;
        this.random = random;
        if (bootstrapEndpoints != null) {
            this.knownEndpoints.putAll(bootstrapEndpoints);
        }
    }

    /** peer endpoint目录的当前快照：{@link RaftNode} 据此更新传输层peer表。 */
    public Map<NodeId, Endpoint> knownEndpoints() {
        return new LinkedHashMap<>(knownEndpoints);
    }

    NodeId self() {
        return self;
    }

    // ---- 成员配置访问（全部从RaftState.config派生）-----------------------

    /** 复制目标：所有投票者（joint含Cold∪Cnew）+ learner，去掉self（已排序）。心跳/AppendEntries发往这些节点。 */
    private List<NodeId> replicationTargets(RaftState st) {
        LinkedHashSet<NodeId> set = new LinkedHashSet<>(st.config.allVoters());
        set.addAll(st.learners);
        set.remove(self);
        List<NodeId> list = new ArrayList<>(set);
        list.sort(Comparator.comparing(NodeId::value));
        return list;
    }

    /**
     * 从log重算<b>当前生效</b>配置：取log尾部index最高的CONFIG entry；log中没有则用snapshot内嵌config；
     * 再没有则用bootstrap。<b>一经append即生效</b>语义由此实现——append/truncate改变log尾部后调用即得正确配置。
     */
    private Configuration computeConfigFromLog() {
        return computeConfigAt(logStorage.lastLogIndex());
    }

    /**
     * 计算 <b>index {@code upTo} 处（含）为止</b>生效的配置：取index ≤ upTo的最高CONFIG entry；无则snapshot
     * 内嵌config；再无则bootstrap。snapshot内嵌的成员信息须是“快照边界处<b>已提交</b>的配置”，故按snapIndex
     * 计算（不能直接用可能领先于snapIndex的未提交 {@link RaftState#config}）。
     */
    private Configuration computeConfigAt(long upTo) {
        for (long i = Math.min(upTo, logStorage.lastLogIndex()); i >= logStorage.firstLogIndex(); i--) {
            LogEntry e = logStorage.getEntry(i);
            if (e.getType() == EntryType.CONFIG) {
                return configFromEntry(e.getData(), i);
            }
        }
        SnapshotMeta snap = meta.snapshotMeta();
        if (snap.getLastIncludedIndex() > 0 && snap.hasConfiguration()) {
            return configFromConfEntry(snap.getConfiguration(), snap.getLastIncludedIndex());
        }
        return bootstrapConfig;
    }

    private Configuration configFromEntry(ByteString data, long index) {
        try {
            return configFromConfEntry(ConfigurationEntry.parseFrom(data), index);
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt CONFIG entry at index " + index, e);
        }
    }

    private Configuration configFromConfEntry(ConfigurationEntry ce, long index) {
        // old_peers非空 → 联合配置；为空 → 简单配置。
        List<NodeId> oldV = new ArrayList<>(ce.getOldPeersCount());
        for (Peer p : ce.getOldPeersList()) {
            oldV.add(NodeId.of(p.getId()));
            learnEndpoint(p);
        }
        List<NodeId> newV = new ArrayList<>(ce.getNewPeersCount());
        for (Peer p : ce.getNewPeersList()) {
            newV.add(NodeId.of(p.getId()));
            learnEndpoint(p);
        }
        return new Configuration(oldV, newV, index);
    }

    /** 从一条CONFIG里的Peer学习其endpoint：host非空时记录（sim写的Peer无host/port，跳过）。 */
    private void learnEndpoint(Peer p) {
        if (!p.getHost().isEmpty() && p.getPort() > 0) {
            knownEndpoints.put(NodeId.of(p.getId()), new Endpoint(p.getHost(), p.getPort()));
        }
    }

    /**
     * 把配置序列化为 {@code ConfigurationEntry}（简单：仅new_peers；联合：old_peers=Cold + new_peers=Cnew）。
     * 每个Peer在endpoint已知时携带host/port，使复制出去的配置自带路由信息——任一follower升为leader
     * 后即能据此路由到全体投票者（含运行时新增的节点）。
     */
    private ConfigurationEntry configToEntry(Configuration cfg) {
        ConfigurationEntry.Builder b = ConfigurationEntry.newBuilder();
        for (NodeId v : cfg.oldVoters()) {
            b.addOldPeers(peerOf(v));
        }
        for (NodeId v : cfg.voters()) {
            b.addNewPeers(peerOf(v));
        }
        return b.build();
    }

    private Peer peerOf(NodeId v) {
        Peer.Builder p = Peer.newBuilder().setId(v.value());
        Endpoint ep = knownEndpoints.get(v);
        if (ep != null) {
            p.setHost(ep.host()).setPort(ep.port());
        }
        return p.build();
    }

    /**
     * snapshot边界 {@code snapIndex}（含）处生效的配置（含joint形态），内嵌进snapshot meta（压缩后log可能不含
     * 任何CONFIG entry，靠它恢复membership）。按snapIndex计算而非直接用可能领先的 {@link RaftState#config}。
     */
    public ConfigurationEntry configForSnapshot(long snapIndex) {
        return configToEntry(computeConfigAt(snapIndex));
    }

    /** 安装快照/重启后，{@link RaftNode} 调用本方法让core从（更新过的）log + snapshot重算生效配置。 */
    public void refreshConfiguration(RaftState st) {
        st.config = computeConfigFromLog();
    }

    // ---- 生命周期/计时器 ----------------------------------------------------

    /** 启动：以follower身份就绪并武装选举计时器（不改动已持久化的term/vote）。从log恢复生效配置。 */
    public void start(RaftState st, StepResult out) {
        st.role = Role.FOLLOWER;
        st.leaderId = null;
        st.clearLeaderBookkeeping();
        st.config = computeConfigFromLog(); // 崩溃恢复：membership派生自持久化的log/snapshot（同时学回endpoint）
        out.refreshTransportPeers = true; // 启动即把（bootstrap + log内学到的）endpoint推给传输层
        armElectionTimer(out);
        log.debug("{} start as FOLLOWER term={} log=[{}..{}] config={}",
                self, meta.currentTerm(), logStorage.firstLogIndex(), logStorage.lastLogIndex(), st.config);
    }

    public void onElectionTimeout(RaftState st, StepResult out) {
        if (st.role == Role.LEADER) {
            return;
        }
        if (!st.config.isVoter(self)) {
            // 非成员（新加入未提升的learner/已被移除的旧成员）绝不发起选举——否则会扰动集群。重新武装计时器，
            // 以便它一旦经CONFIG entry成为voter、且此后leader失联时仍能正常竞选。
            armElectionTimer(out);
            log.debug("{} election timeout ignored (not a voter), re-arm timer", self);
            return;
        }
        log.debug("{} election timeout (role={} term={}) => pre-vote", self, st.role, meta.currentTerm());
        startPreVote(st, out); // 先pre-vote（不自增term），确认能赢再真选举（防扰动）
    }

    public void onHeartbeatTimeout(RaftState st, StepResult out) {
        if (st.role != Role.LEADER) {
            return;
        }
        broadcastAppendEntries(st, out);
        out.timers.add(StepResult.TimerAction.set(StepResult.TimerType.HEARTBEAT, timing.heartbeatNanos()));
    }

    /** 向每个复制目标（voter + learner，去self）复制（按其nextIndex携带entry；已追平则空心跳；被压缩则转InstallSnapshot）。 */
    private void broadcastAppendEntries(RaftState st, StepResult out) {
        for (NodeId p : replicationTargets(st)) {
            replicateTo(st, p, out);
        }
    }

    /** 向单个peer复制：其nextIndex已落在被压缩掉（&lt; firstLogIndex）的log之前时，改发InstallSnapshot。 */
    private void replicateTo(RaftState st, NodeId peer, StepResult out) {
        long next = st.nextIndex.getOrDefault(peer, logStorage.lastLogIndex() + 1);
        if (next < logStorage.firstLogIndex()) {
            out.installTargets.add(peer);
        } else {
            out.sends.add(new StepResult.OutboundRpc(peer, StepResult.RpcKind.APPEND_ENTRIES, appendEntriesTo(st, peer)));
        }
    }

    private AppendEntriesRequest appendEntriesTo(RaftState st, NodeId peer) {
        long next = st.nextIndex.getOrDefault(peer, logStorage.lastLogIndex() + 1);
        long prevIndex = next - 1;
        AppendEntriesRequest.Builder b = AppendEntriesRequest.newBuilder()
                .setTerm(meta.currentTerm())
                .setLeaderId(self.value())
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(logStorage.termAt(prevIndex)) // termAt(0)=0
                .setLeaderCommit(st.commitIndex)
                .setReadContext(st.readContext); // ReadIndex：follower回显以确认leadership
        long last = logStorage.lastLogIndex();
        long batchBytes = 0;
        int batchCount = 0;
        for (long i = next; i <= last; i++) {
            LogEntry e = logStorage.getEntry(i);
            // 始终至少带上第一条（next处）以保证进度；此后按累计字节 + 条数封顶，使单帧不超过传输层上限
            // （见MAX_APPEND_BATCH_BYTES注释：否则巨型帧被拒收、连接关闭、nextIndex永不前进 → 复制永久卡死）。
            if (batchCount > 0
                    && (batchBytes + e.getSerializedSize() > MAX_APPEND_BATCH_BYTES
                    || batchCount >= MAX_APPEND_BATCH_ENTRIES)) {
                break;
            }
            b.addEntries(e);
            batchBytes += e.getSerializedSize();
            batchCount++;
        }
        return b.build();
    }

    // ---- 选举（Pre-Vote → 真选举）---------------------------------------

    /**
     * Pre-Vote：用假想term（{@code currentTerm+1}，不持久化、不改任何人term）问一圈“你会投我吗”；只有过半愿
     * 投才真正自增term发起选举。配合follower的leader-stickiness（见 {@link #onRequestVote}），可避免被分区
     * 节点（其term因反复超时虚高）重连后扰动一个健康的leader。
     */
    private void startPreVote(RaftState st, StepResult out) {
        st.preVoting = true;
        st.preVotesGranted.clear();
        st.preVotesGranted.add(self);
        armElectionTimer(out);
        long assumedTerm = meta.currentTerm() + 1;
        log.debug("{} start pre-vote assumedTerm={} lastIdx={} lastTerm={}",
                self, assumedTerm, logStorage.lastLogIndex(), logStorage.termAt(logStorage.lastLogIndex()));
        broadcastVote(voteRequest(assumedTerm, true, false), st, out);
        maybePreVoteWon(st, out); // 单节点：quorum=1，直接进入真选举
    }

    private void maybePreVoteWon(RaftState st, StepResult out) {
        if (st.preVoting && st.config.hasVoteAgreement(st.preVotesGranted)) {
            startElection(st, false, out);
        }
    }

    /**
     * 真选举：自增并持久化term、投自己、广播RequestVote。{@code transfer} 为leadership transfer（TimeoutNow）
     * 触发时为真，RequestVote带 {@code leader_transfer} 让follower绕过stickiness、立即响应。
     */
    private void startElection(RaftState st, boolean transfer, StepResult out) {
        st.preVoting = false;
        st.preVotesGranted.clear();
        long newTerm = meta.currentTerm() + 1;
        meta.setTermAndVote(newTerm, self.value()); // 原子：自增term + 投自己
        st.role = Role.CANDIDATE;
        st.leaderId = null;
        st.votesGranted.clear();
        st.votesGranted.add(self);
        armElectionTimer(out);
        log.info("{} became CANDIDATE term={} (transfer={})", self, newTerm, transfer);
        broadcastVote(voteRequest(newTerm, false, transfer), st, out);
        maybeBecomeLeader(st, out); // 单节点：quorum=1，立即当选
    }

    private RequestVoteRequest voteRequest(long term, boolean preVote, boolean transfer) {
        long lastIndex = logStorage.lastLogIndex();
        return RequestVoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId(self.value())
                .setLastLogIndex(lastIndex)
                .setLastLogTerm(logStorage.termAt(lastIndex))
                .setPreVote(preVote)
                .setLeaderTransfer(transfer)
                .build();
    }

    /** RequestVote发给所有投票者（joint含Cold∪Cnew；learner不投票）；候选者必是voter，故allVoters含self。 */
    private void broadcastVote(RequestVoteRequest req, RaftState st, StepResult out) {
        for (NodeId p : st.config.allVoters()) {
            if (!p.equals(self)) {
                out.sends.add(new StepResult.OutboundRpc(p, StepResult.RpcKind.REQUEST_VOTE, req));
            }
        }
    }

    public void onVoteResponse(RaftState st, NodeId from, RequestVoteResponse resp, StepResult out) {
        if (resp.getTerm() > meta.currentTerm()) { // 发现更高term（pre-vote响应回的是peer的currentTerm）→ 退位
            log.debug("{} vote resp from {} carries higher term {} > {} => step down",
                    self, from, resp.getTerm(), meta.currentTerm());
            becomeFollower(st, resp.getTerm(), null, out);
            return;
        }
        if (resp.getPreVote()) { // pre-vote响应：计票，过半则进入真选举（绝不改term）
            if (st.preVoting && resp.getVoteGranted()) {
                st.preVotesGranted.add(from);
                log.debug("{} pre-vote from {} granted ({}/{})",
                        self, from, st.preVotesGranted.size(), st.config.size());
                maybePreVoteWon(st, out);
            }
            return;
        }
        if (st.role != Role.CANDIDATE || resp.getTerm() != meta.currentTerm()) {
            return; // 过期/已退位的real-vote响应：安全忽略
        }
        if (resp.getVoteGranted()) {
            st.votesGranted.add(from);
            log.debug("{} vote from {} granted term={} ({}/{})",
                    self, from, meta.currentTerm(), st.votesGranted.size(), st.config.size());
            maybeBecomeLeader(st, out);
        }
    }

    private void maybeBecomeLeader(RaftState st, StepResult out) {
        if (st.role == Role.CANDIDATE && st.config.hasVoteAgreement(st.votesGranted)) {
            becomeLeader(st, out);
        }
    }

    /**
     * 处理RequestVote。{@code leaderIsLive}（由 {@link RaftNode} 用时钟 + 最近leader接触算出）为真且非transfer
     * 时，<b>忽略</b>该请求（pre与real皆然，且不更新term）——这是leader-stickiness防扰动的关键：跟着健康
     * leader的follower不会把票投给（或pre-vote给）一个企图扰动的高term节点。
     */
    public RequestVoteResponse onRequestVote(RaftState st, RequestVoteRequest req, boolean leaderIsLive, StepResult out) {
        long term = meta.currentTerm();
        boolean preVote = req.getPreVote();
        if (leaderIsLive && !req.getLeaderTransfer()) {
            log.debug("{} vote req from {} REJECTED (stickiness, live leader term={})",
                    self, req.getCandidateId(), term);
            return voteResp(term, false, preVote); // leader-stickiness：忽略，不更新term
        }
        if (preVote) {
            // pre-vote：绝不更新term/vote。授予iff候选者假想term不低于我且log足够新。
            boolean grant = req.getTerm() >= term && isLogUpToDate(req.getLastLogTerm(), req.getLastLogIndex());
            log.debug("{} preVote from {} term={} grant={}", self, req.getCandidateId(), req.getTerm(), grant);
            return voteResp(term, grant, true);
        }
        if (req.getTerm() > term) {
            becomeFollower(st, req.getTerm(), null, out);
            term = req.getTerm();
        }
        boolean grant = false;
        String denyReason = null;
        if (req.getTerm() == term) {
            String votedFor = meta.votedFor();
            boolean canVote = votedFor == null || votedFor.equals(req.getCandidateId());
            if (canVote && isLogUpToDate(req.getLastLogTerm(), req.getLastLogIndex())) {
                grant = true;
                meta.setTermAndVote(term, req.getCandidateId());
                armElectionTimer(out); // 授票后重置选举计时器
            } else if (votedFor != null && !votedFor.equals(req.getCandidateId())) {
                denyReason = "alreadyVotedFor=" + votedFor;
            } else if (!isLogUpToDate(req.getLastLogTerm(), req.getLastLogIndex())) {
                denyReason = "logNotUpToDate (theirIdx=" + req.getLastLogIndex() + " myIdx=" + logStorage.lastLogIndex() + ")";
            }
        } else {
            denyReason = "termStale";
        }
        log.debug("{} vote req from {} reqTerm={} myTerm={} grant={}{}",
                self, req.getCandidateId(), req.getTerm(), term, grant,
                denyReason == null ? "" : " (deny: " + denyReason + ")");
        return voteResp(term, grant, false);
    }

    private RequestVoteResponse voteResp(long term, boolean grant, boolean preVote) {
        return RequestVoteResponse.newBuilder()
                .setTerm(term)
                .setVoteGranted(grant)
                .setPreVote(preVote)
                .build();
    }

    // ---- leadership transfer -------------------------------------------

    /**
     * 发起leadership transfer（仅leader）。设置 {@code transferTarget}（期间拒绝新propose）；目标已追平
     * （{@code matchIndex==lastLogIndex}）则立即发TimeoutNow，否则先复制追平、待其追平后在
     * {@link #onAppendEntriesResponse} 里再发。
     */
    public void transferLeadership(RaftState st, NodeId target, StepResult out) {
        if (st.role != Role.LEADER) {
            throw new NotLeaderException(st.leaderId);
        }
        if (target.equals(self) || !st.config.isVoter(target)) {
            throw new IllegalArgumentException("invalid transfer target: " + target);
        }
        st.transferTarget = target;
        // 放弃超时：TimeoutNow是fire-and-forget、可能丢失，或目标永远追不平；超时未完成则取消转移、恢复propose
        // （Raft论文的标准做法），否则transferTarget会永久置位、leader永久拒绝所有写。
        out.timers.add(StepResult.TimerAction.set(StepResult.TimerType.TRANSFER, timing.electionMaxNanos()));
        log.info("{} transferLeadership target={} (catch-up={} lastIdx={})",
                self, target, st.matchIndex.getOrDefault(target, 0L), logStorage.lastLogIndex());
        if (st.matchIndex.getOrDefault(target, 0L) >= logStorage.lastLogIndex()) {
            out.timeoutNowTarget = target; // 已追平：立即让位
        } else {
            replicateTo(st, target, out); // 先追平；追平后发TimeoutNow
        }
    }

    /** 转移放弃超时：仍是leader且转移未完成 → 清除transferTarget，恢复接受propose。 */
    public void onTransferTimeout(RaftState st, StepResult out) {
        if (st.role == Role.LEADER && st.transferTarget != null) {
            st.transferTarget = null;
        }
    }

    /** 收到leader的TimeoutNow：term不旧且我不是leader → 立即发起一次transfer选举（带leader_transfer绕过stickiness）。 */
    public void onTimeoutNow(RaftState st, TimeoutNowRequest req, StepResult out) {
        if (req.getTerm() < meta.currentTerm() || st.role == Role.LEADER) {
            return; // 陈旧/我已是leader
        }
        log.info("{} TimeoutNow from {} term={} => start transfer election",
                self, req.getLeaderId(), req.getTerm());
        startElection(st, true, out);
    }

    /** 候选者的log是否“至少和我一样新”——先比lastLogTerm，再比lastLogIndex。 */
    private boolean isLogUpToDate(long candLastTerm, long candLastIndex) {
        long myLastIndex = logStorage.lastLogIndex();
        long myLastTerm = logStorage.termAt(myLastIndex);
        if (candLastTerm != myLastTerm) {
            return candLastTerm > myLastTerm;
        }
        return candLastIndex >= myLastIndex;
    }

    // ---- 角色转换 ------------------------------------------------------------

    private void becomeFollower(RaftState st, long term, NodeId leader, StepResult out) {
        boolean wasLeader = st.role == Role.LEADER;
        if (term > meta.currentTerm()) {
            meta.setTermAndVote(term, null);
            log.debug("{} term bump => newTerm={} (was {}) from {}", self, term, meta.currentTerm(), leader);
        }
        if (wasLeader) {
            // 退位：让RaftNode失败本leader尚未提交的pending propose
            log.info("{} stepped down: no longer leader (newTerm={} leader={})", self, term, leader);
            out.leadershipLost = true;
        }
        st.role = Role.FOLLOWER;
        st.leaderId = leader;
        st.clearLeaderBookkeeping();
        armElectionTimer(out);
    }

    private void becomeLeader(RaftState st, StepResult out) {
        st.role = Role.LEADER;
        st.leaderId = self;
        st.clearLeaderBookkeeping(); // 清空learner：新leader不延续上一任的在途add（clear不动config）
        long last = logStorage.lastLogIndex();
        st.nextIndex.put(self, last + 1);
        st.matchIndex.put(self, last); // 候选者必是voter，自身视作已复制到last
        for (NodeId p : st.config.allVoters()) { // joint：含Cold∪Cnew
            if (!p.equals(self)) {
                st.nextIndex.put(p, last + 1);
                st.matchIndex.put(p, 0L);
            }
        }
        out.timers.add(StepResult.TimerAction.cancel(StepResult.TimerType.ELECTION));
        log.info("{} became LEADER term={} lastIdx={} config={}", self, meta.currentTerm(), last, st.config);
        // 追加当前term的NO-OP：给新leader一条当前term的entry以便推进commit（Fig 8），
        // 并作为ReadIndex的门槛noOpIndex。
        long noop = appendAndTrack(st, EntryType.NOOP, ByteString.EMPTY);
        st.noOpIndex = noop;
        out.timers.add(StepResult.TimerAction.set(StepResult.TimerType.HEARTBEAT, timing.heartbeatNanos()));
        broadcastAppendEntries(st, out); // 立即复制（含NOOP），并作为初始心跳压制其它选举
        // （review修复，liveness）：新当选的leader若继承了一个<b>已提交的联合配置</b>（commitIndex 已 ≥ 其index，
        // 如恰在joint与Cnew两次fsync之间崩溃后重启、或单节点NOOP即时提交），须像其它commit-advance处一样立即
        // 驱动过渡——否则在自身即满足两侧多数派、无peer会回响应的退化情形下会永久卡在joint。maybeFinishJoint幂等
        // （appendConfig把config翻成简单Cnew → isJoint()变false，不会重复追加）。
        maybeFinishJoint(st, out);
    }

    // ---- propose / commit ----------------------------------------------------

    /** leader追加一条DATA entry并返回其index；非leader 或正在leadership transfer时抛 {@link NotLeaderException}。 */
    public long propose(RaftState st, byte[] command, StepResult out) {
        if (st.role != Role.LEADER || st.transferTarget != null) {
            throw new NotLeaderException(st.leaderId); // 转移期间停止接受新写，让目标能追平到稳定的lastLogIndex
        }
        long index = appendAndTrack(st, EntryType.DATA, ByteString.copyFrom(command));
        broadcastAppendEntries(st, out); // 立即复制以降低提交延迟（否则等下一次心跳）
        return index;
    }

    /** 追加一条entry，更新leader自身match/next，并尝试推进commit；返回该entry的index。 */
    private long appendAndTrack(RaftState st, EntryType type, ByteString data) {
        long index = logStorage.lastLogIndex() + 1;
        long term = meta.currentTerm();
        LogEntry entry = LogEntry.newBuilder().setTerm(term).setIndex(index).setType(type).setData(data).build();
        logStorage.appendEntries(List.of(entry));
        st.matchIndex.put(self, index);
        st.nextIndex.put(self, index + 1);
        // 将在此向各peer发送AppendEntries复制本批entry。
        maybeAdvanceCommit(st);
        return index;
    }

    /**
     * Leader提交规则（Figure 8）：在多数派已复制、且属于<b>当前term</b> 的最大index上推进commitIndex。多数派由
     * {@link Configuration#isCommittedAt} 判定：simple=Cnew多数派；<b>joint=Cold多数派且Cnew多数派</b>
     * （learner不计入；leader自身若已移出配置，其matchIndex也不计入——见 {@link #checkSelfRemoval}）。
     */
    private void maybeAdvanceCommit(RaftState st) {
        if (st.role != Role.LEADER) {
            return;
        }
        long term = meta.currentTerm();
        for (long n = logStorage.lastLogIndex(); n > st.commitIndex; n--) {
            if (logStorage.termAt(n) != term) {
                break; // 只直接提交当前term的entry；更低index的term不会更大
            }
            if (st.config.isCommittedAt(n, v -> st.matchIndex.getOrDefault(v, 0L))) {
                log.debug("{} commit advanced {} -> {} (term={})", self, st.commitIndex, n, term);
                st.commitIndex = n;
                break;
            }
        }
    }

    /**
     * 自我移除退位：leader把自身移出投票者集合后<b>仍继续领导</b>以推进该Cnew的提交
     * （其自身matchIndex不计入Cnew的多数派）；一旦Cnew提交，立即退位。退位后它以非成员follower身份存在，
     * 不再竞选；余下的Cnew投票者超时后选出新leader（活性由此保证）。
     */
    private void checkSelfRemoval(RaftState st, StepResult out) {
        if (st.role == Role.LEADER
                && !st.config.isVoter(self)
                && st.commitIndex >= st.config.index()
                && st.config.index() > 0) {
            log.info("{} self-removal Cnew committed (idx={}) => stepping down", self, st.config.index());
            becomeFollower(st, meta.currentTerm(), null, out); // term不变；置leadershipLost，失败pending写/读
        }
    }

    // ---- 成员变更（single-server）----------------------------------------

    /**
     * 添加一个服务器（仅leader）。新服务器先以非投票learner身份加入并开始追赶（catch-up）；其matchIndex追平到
     * 调用时的 {@code lastLogIndex} 后，由 {@link #maybePromoteLearner} 自动追加一条 {@code CONFIG} entry把它提升
     * 为投票者。前置条件见 {@link #requireConfigChangeAllowed}。
     */
    public void addServer(RaftState st, NodeId newServer, StepResult out) {
        addServer(st, newServer, null, out);
    }

    /**
     * 带endpoint的 {@link #addServer}——运行时新增节点经此提供 {@code host:port}，记入endpoint目录使leader能
     * <b>立即路由</b>到该learner开始追赶，并把endpoint写进随后追加的 {@code CONFIG}（复制给全体，故任一新leader也能路由）。
     */
    public void addServer(RaftState st, NodeId newServer, Endpoint endpoint, StepResult out) {
        requireConfigChangeAllowed(st);
        if (newServer.equals(self)) {
            throw new IllegalArgumentException("cannot add self");
        }
        if (st.config.isVoter(newServer)) {
            throw new IllegalArgumentException("already a voter: " + newServer);
        }
        if (endpoint != null) {
            knownEndpoints.put(newServer, endpoint); // 记录endpoint：先用于路由learner，再写入提升CONFIG
            out.refreshTransportPeers = true;
        }
        st.learners.add(newServer);
        st.addingServer = newServer;
        st.addingServerTargetIndex = logStorage.lastLogIndex(); // 追平到当前末尾即可提升（持续流量下末尾仍在前进，但门槛固定）
        st.nextIndex.put(newServer, logStorage.lastLogIndex() + 1);
        st.matchIndex.put(newServer, 0L);
        log.info("{} addServer {} as learner, catch-up target idx={}", self, newServer, st.addingServerTargetIndex);
        replicateTo(st, newServer, out); // 立即开始追赶（后续每次心跳持续推进）
    }

    /**
     * 移除一个服务器（仅leader）。追加一条把该投票者移出的 {@code CONFIG} entry（一经append即生效）。若移除的是
     * leader自身，leader继续领导直至该Cnew提交后退位（{@link #checkSelfRemoval}）。返回该CONFIG entry的index。
     */
    public long removeServer(RaftState st, NodeId server, StepResult out) {
        requireConfigChangeAllowed(st);
        if (!st.config.isVoter(server)) {
            throw new IllegalArgumentException("not a current voter: " + server);
        }
        if (st.config.size() <= 1) {
            throw new IllegalStateException("cannot remove the last voter");
        }
        log.info("{} removeServer {} from config (remaining voters: {})", self, server, st.config.size() - 1);
        return appendConfig(st, st.config.withVoterRemoved(server, 0L), out);
    }

    /**
     * <b>原子多服务器成员变更（joint consensus）</b>：把投票者集合一步换成 {@code newVoters}（可同时增/删多个）。
     * 仅leader。追加一条<b>联合配置 C_{old,new}</b>（old=当前投票者、new=newVoters，一经append即生效）——此后任何
     * quorum须同时是Cold与Cnew 的多数派；联合配置提交后由 {@link #maybeFinishJoint} 自动追加最终的Cnew简单配置。
     * 返回联合配置entry的index。前置条件（{@link #requireConfigChangeAllowed}）。
     */
    public long changeMembership(RaftState st, Collection<NodeId> newVoters, StepResult out) {
        return changeMembership(st, newVoters, Map.of(), out);
    }

    /**
     * 带endpoint的 {@link #changeMembership}——任何 {@code newVoters} 中的新节点经 {@code endpoints} 提供
     * {@code host:port}，记入目录并写进联合配置，使joint期间leader能路由到它们、它们也能在两侧多数派中ack。
     */
    public long changeMembership(RaftState st,
                                 Collection<NodeId> newVoters,
                                 Map<NodeId, Endpoint> endpoints,
                                 StepResult out) {

        requireConfigChangeAllowed(st);
        if (st.config.isJoint()) {
            throw new IllegalStateException("a joint configuration change is already in progress");
        }
        LinkedHashSet<NodeId> target = new LinkedHashSet<>(newVoters);
        if (target.isEmpty()) {
            throw new IllegalArgumentException("new voter set must be non-empty");
        }
        if (endpoints != null && !endpoints.isEmpty()) {
            knownEndpoints.putAll(endpoints);
            out.refreshTransportPeers = true;
        }
        if (!target.contains(self)) {
            // 允许移除自身（leader在Cnew提交后退位），但目标集合不能为空——上面已校验。
        }
        // 新加入但日志落后的服务器作为复制目标（allVoters含Cnew）会被持续复制追平，从而能在Cnew多数派中ack。
        return appendConfig(st, st.config.enterJoint(target, 0L), out);
    }

    /** learner追平到提升门槛 → 在前置条件满足时追加CONFIG把它从learner提升为voter（addServer的第二步）。 */
    private void maybePromoteLearner(RaftState st, NodeId from, StepResult out) {
        if (!from.equals(st.addingServer)
                || st.matchIndex.getOrDefault(from, 0L) < st.addingServerTargetIndex) {
            return;
        }
        if (!configChangeReady(st)) {
            return; // 暂不满足前置（如本term no-op尚未提交）：保持learner，待后续响应/心跳重试
        }
        NodeId added = st.addingServer;
        st.addingServer = null;
        st.learners.remove(added); // learner → voter
        log.info("{} promote learner {} => voter (matched idx={} >= target={})",
                self, added, st.matchIndex.getOrDefault(added, 0L), st.addingServerTargetIndex);
        appendConfig(st, st.config.withVoterAdded(added, 0L), out);
        out.appendedConfigServer = added; // RaftNode据此把按id暂存的add future迁到out.appendedConfigIndex下
    }

    /**
     * 追加一条CONFIG entry（一经append即生效），复制并尝试推进commit；返回其index。{@code target} 可为简单或联合
     * 配置（单服务器/joint共用）；其index由本方法以实际log index重建。
     */
    private long appendConfig(RaftState st, Configuration target, StepResult out) {
        long index = logStorage.lastLogIndex() + 1;
        long term = meta.currentTerm();
        Configuration cfg = new Configuration(target.oldVoters(), target.voters(), index);
        LogEntry entry = LogEntry.newBuilder()
                .setTerm(term)
                .setIndex(index)
                .setType(EntryType.CONFIG)
                .setData(configToEntry(cfg).toByteString())
                .build();
        logStorage.appendEntries(List.of(entry));
        st.config = cfg; // applied-on-append（caller-side）
        st.matchIndex.put(self, index); // self即使已不在Cnew也照记（非voter不会被计入多数派）
        st.nextIndex.put(self, index + 1);
        out.appendedConfigIndex = index;
        out.refreshTransportPeers = true; // 配置变化 → 刷新传输层peer表（leader据此能路由到新增节点）
        // 复制给当前复制目标（joint：Cold∪Cnew的投票者 + learner）。被移除的节点不在replicationTargets中、不会收到
        // 该CONFIG（其扰动由Pre-Vote + stickiness + log-up-to-date抑制）。
        broadcastAppendEntries(st, out);
        maybeAdvanceCommit(st);
        checkSelfRemoval(st, out); // 移除自身的Cnew提交 → 退位
        maybeFinishJoint(st, out); // 联合配置提交 → 追加最终Cnew
        return index;
    }

    /**
     * 联合配置过渡：当前若为<b>已提交的</b>联合配置 C_{old,new}，leader自动追加最终的Cnew简单配置。此后
     * quorum仅需Cnew多数派；待Cnew提交，变更完成（若leader不在Cnew，则经 {@link #checkSelfRemoval} 退位）。
     */
    private void maybeFinishJoint(RaftState st, StepResult out) {
        if (st.role == Role.LEADER
                && st.config.isJoint()
                && st.config.index() > 0
                && st.commitIndex >= st.config.index()) {
            log.info("{} joint config committed (idx={}) => appending final Cnew", self, st.config.index());
            appendConfig(st, st.config.leaveJoint(0L), out); // Cnew简单配置（appendConfig设out.appendedConfigIndex）
            out.appendedFinalConfigForJoint = true; // RaftNode：把changeMembership future迁到该Cnew index下
        }
    }

    /** 成员变更前置（抛异常版，addServer/removeServer入口用）。不满足即拒绝，避免不安全的并发/陈旧变更。 */
    private void requireConfigChangeAllowed(RaftState st) {
        if (st.role != Role.LEADER || st.transferTarget != null) {
            throw new NotLeaderException(st.leaderId);
        }
        if (st.addingServer != null) {
            throw new IllegalStateException("a server is already being added (one change at a time)");
        }
        // 前置B（leader completeness）：leader必须已在<b>当前term</b> 提交一条entry（即选举后的NO-OP）——
        // 确保它掌握最新的已提交配置，否则一个尚未补齐最新config的新leader可能基于陈旧config发起变更而不安全。
        if (st.noOpIndex == 0 || st.commitIndex < st.noOpIndex) {
            throw new IllegalStateException(
                    "leader has not yet committed an entry in its current term (membership-change precondition)");
        }
        // 前置A（一次一个、且上一个已提交）：当前生效配置必须已提交——保证log中至多一个未提交的配置变更，
        // 杜绝“applied-on-append 的未提交Cnew被覆盖”引发的不相交多数派bug（单服务器变更安全性的另一半）。
        if (st.config.index() > st.commitIndex) {
            throw new IllegalStateException("a configuration change is already in progress (must commit first)");
        }
    }

    /** 成员变更前置（布尔版，learner提升用）：条件未满足时不抛异常、保持learner待重试。 */
    private boolean configChangeReady(RaftState st) {
        return st.role == Role.LEADER
                && st.transferTarget == null
                && st.noOpIndex > 0
                && st.commitIndex >= st.noOpIndex
                && st.config.index() <= st.commitIndex;
    }

    // ---- AppendEntries（follower侧）+ 响应处理（leader侧）---------------------

    /** Follower处理AppendEntries：term/leader认领、prevLog一致性、truncate-and-append、commit推进。 */
    public AppendEntriesResponse onAppendEntries(RaftState st, AppendEntriesRequest req, StepResult out) {
        long term = meta.currentTerm();
        long readCtx = req.getReadContext(); // 原样回显，供leader确认ReadIndex的leadership
        if (req.getTerm() < term) {
            log.debug("{} appendEntries from {} REJECT (stale term {} < {})",
                    self, req.getLeaderId(), req.getTerm(), term);
            return appendResp(term, readCtx, false, 0, 0); // 拒绝陈旧leader
        }
        // 合法leader（term >= 我）：认领leader、（必要时）退位、重置选举计时器
        NodeId leader = NodeId.of(req.getLeaderId());
        if (req.getTerm() > term) {
            becomeFollower(st, req.getTerm(), leader, out);
            term = req.getTerm();
        } else if (st.role != Role.FOLLOWER) {
            becomeFollower(st, term, leader, out); // 同term内出现leader：candidate/异常leader退为follower
        } else {
            st.leaderId = leader;
            st.preVoting = false; // 听到健康leader → 放弃进行中的pre-vote
            st.preVotesGranted.clear();
            armElectionTimer(out);
        }

        long prevIndex = req.getPrevLogIndex();
        if (prevIndex > logStorage.lastLogIndex()) {
            log.debug("{} appendEntries from {} REJECT (prevIdx={} > myLast={}) backtrack={}",
                    self, leader, prevIndex, logStorage.lastLogIndex(), logStorage.lastLogIndex() + 1);
            return appendResp(term, readCtx, false, logStorage.lastLogIndex() + 1, 0); // 缺失：从我的末尾+1回退
        }
        if (prevIndex > 0
                && prevIndex < logStorage.firstLogIndex()
                && prevIndex != meta.snapshotMeta().getLastIncludedIndex()) {
            // prevIndex处的entry已被压缩、且不是快照边界——无法校验prevLogTerm（termAt会越界抛出，把本节点
            // 拖入“永远拒绝→leader重试同一探测”的死循环）。让leader从我的firstLogIndex重试：其前一条恰是
            // 快照边界（firstLogIndex-1），可被termAt服务，从而经AppendEntries优雅追平。
            log.debug("{} appendEntries from {} REJECT (prevIdx={} compacted, firstIdx={}) backtrack",
                    self, leader, prevIndex, logStorage.firstLogIndex());
            return appendResp(term, readCtx, false, logStorage.firstLogIndex(), 0);
        }
        if (prevIndex > 0 && logStorage.termAt(prevIndex) != req.getPrevLogTerm()) {
            long conflictTerm = logStorage.termAt(prevIndex);
            log.debug("{} appendEntries from {} REJECT (prevIdx={} termConflict mine={} theirs={}) backtrack",
                    self, leader, prevIndex, conflictTerm, req.getPrevLogTerm());
            return appendResp(term, readCtx, false, firstIndexOfTerm(conflictTerm, prevIndex), conflictTerm);
        }
        // prevLog匹配：truncate-and-append（绝不低于commitIndex）
        if (appendFromLeader(st, prevIndex, req.getEntriesList())) {
            out.refreshTransportPeers = true; // 生效配置变化 → 刷新传输层peer表（学到新增节点endpoint）
        }
        long lastNew = prevIndex + req.getEntriesCount();
        long prevCommit = st.commitIndex;
        if (req.getLeaderCommit() > st.commitIndex) {
            st.commitIndex = Math.min(req.getLeaderCommit(), lastNew);
        }
        if (log.isDebugEnabled()) {
            int n = req.getEntriesCount();
            log.debug("{} appendEntries from {} ACCEPT prevIdx={} entries={} lastNew={} commit={}->{}",
                    self, leader, prevIndex, n, lastNew, prevCommit, st.commitIndex);
        }
        return appendResp(term, readCtx, true, 0, 0);
    }

    private boolean appendFromLeader(RaftState st, long prevIndex, List<LogEntry> entries) {
        boolean tailChanged = false; // 是否append了新entry或截断了尾部——可能改变生效配置
        long idx = prevIndex;
        for (LogEntry e : entries) {
            idx++;
            if (idx < logStorage.firstLogIndex()) {
                continue; // 已在快照内（已应用）——幂等跳过，绝不对被压缩的index调termAt（会越界）
            }
            if (idx <= logStorage.lastLogIndex()) {
                if (logStorage.termAt(idx) == e.getTerm()) {
                    continue; // 已存在且term匹配（重传幂等）
                }
                if (idx <= st.commitIndex) {
                    throw new IllegalStateException("refusing to truncate committed index " + idx);
                }
                logStorage.truncateSuffix(idx - 1); // 恰在第一个不同term处截断
                tailChanged = true; // 截断可能移除当前生效的CONFIG entry
            }
            logStorage.appendEntries(List.of(e));
            tailChanged = true;
        }
        if (tailChanged) {
            // 成员配置一经append即生效（caller-side）：log尾部一变就从log重算生效配置——
            // 新增的CONFIG entry立即生效，被截断掉的CONFIG则回退到其之前的配置（或snapshot/bootstrap）。
            st.config = computeConfigFromLog();
        }
        return tailChanged;
    }

    /**
     * Leader处理AppendEntriesResponse：higher-term退位；成功推进match/commit；失败按冲突信息回退并重试。
     *
     * <p>{@code replicatedThrough} = 本次RPC的 {@code prevLogIndex + entries.size()}，即leader <b>实际复制
     * 到</b>的index。成功时必须用它（而非follower上报的整段 {@code lastLogIndex}）来推进matchIndex——后者
     * 可能含尚未匹配的旧term尾部，否则会虚增matchIndex（错误提交，破坏State Machine Safety）并使nextIndex
     * 越界（导致termAt抛IndexOutOfBounds）。matchIndex单调不回退。
     */
    public void onAppendEntriesResponse(
            RaftState st, NodeId from, AppendEntriesResponse resp, long replicatedThrough, StepResult out) {
        if (resp.getTerm() > meta.currentTerm()) { // 陷阱 #1：回复携带更高term也要退位
            becomeFollower(st, resp.getTerm(), null, out);
            return;
        }
        if (st.role != Role.LEADER || resp.getTerm() != meta.currentTerm()) {
            return; // 过期/已退位的响应：安全忽略
        }
        // ReadIndex：任何当前term的响应（含正在回退的follower的【拒绝】）都证明该peer仍跟随本leader本
        // term——记录其回显的read_context、重算被quorum确认的最高context。leadership确认只看“是否跟随”、
        // 与log内容无关，故对拒绝同样安全；否则当回退中（或宕机）follower的ack是凑够quorum所必需时，读
        // 会在leadership实际握持的情况下永久挂起。
        st.ackedContext.put(from, Math.max(st.ackedContext.getOrDefault(from, 0L), resp.getReadContext()));
        recomputeConfirmedReadContext(st);
        if (resp.getSuccess()) {
            long match = Math.max(st.matchIndex.getOrDefault(from, 0L), replicatedThrough); // 单调
            st.matchIndex.put(from, match);
            st.nextIndex.put(from, match + 1);
            if (log.isDebugEnabled()) {
                log.debug("{} appendResp from {} OK match={}/{} next={}",
                        self, from, match, logStorage.lastLogIndex(), match + 1);
            }
            maybeAdvanceCommit(st);
            checkSelfRemoval(st, out); // 移除自身的Cnew可能刚被quorum提交 → 退位（此后不再做leader动作）
            maybeFinishJoint(st, out); // 联合配置可能刚被两侧多数派提交 → 追加最终Cnew
            if (st.role == Role.LEADER) {
                if (from.equals(st.transferTarget) && match >= logStorage.lastLogIndex()) {
                    log.info("{} transfer target {} caught up (match={} >= lastIdx={}), sending TimeoutNow",
                            self, from, match, logStorage.lastLogIndex());
                    out.timeoutNowTarget = from; // leadership transfer：目标已追平 → 让位（发TimeoutNow）
                }
                maybePromoteLearner(st, from, out); // learner追平 → 追加CONFIG把它提升为voter
            }
        } else {
            // 回退nextIndex，但绝不低于已知matchIndex+1：乱序/重复的【陈旧】失败响应（可能在一条已抬高matchIndex
            // 的成功响应之后才到达）否则会把nextIndex拖到matchIndex 之下，造成对follower已有entry的重复发送，
            // 甚至（若退到firstLogIndex之下）触发不必要的InstallSnapshot。matchIndex由成功响应单调抬升、可靠。
            long known = st.matchIndex.getOrDefault(from, 0L);
            long newNext = Math.max(known + 1, Math.max(1, backtrack(st, from, resp)));
            if (log.isDebugEnabled()) {
                log.debug("{} appendResp from {} FAIL backtrack next {} -> {} (match={} conflictIdx={} conflictTerm={})",
                        self, from, known + 1, newNext, known, resp.getConflictIndex(), resp.getConflictTerm());
            }
            st.nextIndex.put(from, newNext);
            replicateTo(st, from, out); // 回退后若已低于firstLogIndex，则转为InstallSnapshot
        }
    }

    // ---- ReadIndex（线性一致读）--------------------------------------------

    /** ReadIndex票据：线性一致读需同时满足leadership确认（{@code confirmContext}）与状态追平（{@code readIndex}）。 */
    public record ReadTicket(long readIndex, long confirmContext) {
    }

    /**
     * 发起一次ReadIndex（非leader抛 {@link NotLeaderException}）。捕获
     * {@code readIndex = max(commitIndex, noOpIndex)}——其中 {@code noOpIndex} 是当前term选举后追加的NO-OP：
     * 读须等 {@code lastApplied >= readIndex} 才提供，从而蕴含“当前term的NO-OP必须先提交”（leader由此确信
     * 自己掌握最新的已提交状态）。随后自增一个新的确认context并立即广播一轮心跳。{@link RaftNode} 在
     * {@code confirmContext <= confirmedReadContext}（quorum心跳ack → 确认仍是leader）且
     * {@code lastApplied >= readIndex} 后提供读——此时读到的值不早于任何在本读开始前已被ack的写（线性一致）。
     */
    public ReadTicket startRead(RaftState st, boolean leaseValid, StepResult out) {
        if (st.role != Role.LEADER) {
            throw new NotLeaderException(st.leaderId);
        }
        long readIndex = Math.max(st.commitIndex, st.noOpIndex);
        if (leaseValid) {
            // leader租约快速路径（opt-in）：租约保证此刻仍是唯一leader，无需再发心跳轮确认。
            // confirmContext = 0 恒 <= confirmedReadContext，读只需等lastApplied>=readIndex。
            return new ReadTicket(readIndex, 0);
        }
        long confirmContext = ++st.readContext;
        recomputeConfirmedReadContext(st); // self的context自增，刷新派生值（单节点即刻确认）
        broadcastAppendEntries(st, out); // 立即发一轮心跳以确认leadership
        return new ReadTicket(readIndex, confirmContext);
    }

    /**
     * 被quorum ack的最高read_context（self视作已ack自己的最新context）——与commit同构。simple=Cnew quorum大；
     * <b>joint=Cold与Cnew各自第quorum大的较小者</b>（leader须被两侧多数派同时确认）。learner不计入。
     */
    private void recomputeConfirmedReadContext(RaftState st) {
        st.confirmedReadContext =
                st.config.confirmedContext(
                        p -> p.equals(self) ? st.readContext : st.ackedContext.getOrDefault(p, 0L));
    }

    // ---- InstallSnapshot ------------------------------------------------------

    /** core对一条InstallSnapshot请求的决策；IO（写块/restore SM/reset log）由 {@link RaftNode} 执行。 */
    public record InstallAction(boolean accept, boolean install, long term) {
        static InstallAction reject(long term) {
            return new InstallAction(false, false, term);
        }

        static InstallAction install(long term) {
            return new InstallAction(true, true, term);
        }

        static InstallAction skip(long term) {
            return new InstallAction(true, false, term);
        }
    }

    /**
     * Follower处理InstallSnapshot：term/leader认领、（必要时）退位、重置选举计时器（与onAppendEntries同）。
     * 返回决策：陈旧term → 拒绝；snapshot不比已应用的新（{@code last_included_index <= lastApplied}）→ 跳过
     * 安装（安装会让lastApplied回退、丢已应用状态），但仍接受协议以便leader完成；否则 → 接受并安装。
     */
    public InstallAction onInstallSnapshot(RaftState st, InstallSnapshotRequest req, StepResult out) {
        long term = meta.currentTerm();
        if (req.getTerm() < term) {
            log.debug("{} installSnapshot from {} REJECT (stale term {} < {})",
                    self, req.getLeaderId(), req.getTerm(), term);
            return InstallAction.reject(term); // 陈旧leader
        }
        NodeId leader = NodeId.of(req.getLeaderId());
        if (req.getTerm() > term) {
            becomeFollower(st, req.getTerm(), leader, out);
            term = req.getTerm();
        } else if (st.role != Role.FOLLOWER) {
            becomeFollower(st, term, leader, out); // 同term内出现leader：candidate退为follower
        } else {
            st.leaderId = leader;
            st.preVoting = false; // 听到健康leader → 放弃进行中的pre-vote
            st.preVotesGranted.clear();
            armElectionTimer(out);
        }
        if (req.getMeta().getLastIncludedIndex() <= st.lastApplied) {
            log.debug("{} installSnapshot from {} SKIP (meta.idx={} <= applied={})",
                    self, leader, req.getMeta().getLastIncludedIndex(), st.lastApplied);
            return InstallAction.skip(term);
        }
        log.info("{} installSnapshot from {} ACCEPT (meta.idx={} term={} replaces applied={})",
                self, leader, req.getMeta().getLastIncludedIndex(),
                req.getMeta().getLastIncludedTerm(), st.lastApplied);
        return InstallAction.install(term);
    }

    /** RaftNode完成SM restore + log.reset后调用：把commit/applied推进到snapshot边界。 */
    public void completeInstall(RaftState st, SnapshotMeta snap) {
        long idx = snap.getLastIncludedIndex();
        if (idx > st.commitIndex) {
            st.commitIndex = idx;
        }
        st.lastApplied = idx;
    }

    /**
     * Leader处理InstallSnapshotResponse：higher-term退位。{@code complete}（RaftNode在收到对 {@code done=true}
     * 块的响应时为真）时把该peer的match/next推进到snapshot 之后、尝试推进commit、并恢复常规复制；未完成时由RaftNode续发下一块。
     */
    public void onInstallSnapshotResponse(
            RaftState st,
            NodeId from,
            InstallSnapshotResponse resp,
            long snapshotIndex,
            boolean complete,
            StepResult out) {
        if (resp.getTerm() > meta.currentTerm()) { // 陷阱 #1
            becomeFollower(st, resp.getTerm(), null, out);
            return;
        }
        if (st.role != Role.LEADER || resp.getTerm() != meta.currentTerm()) {
            return; // 过期/已退位的响应：安全忽略
        }
        if (complete) {
            long match = Math.max(st.matchIndex.getOrDefault(from, 0L), snapshotIndex); // 单调
            st.matchIndex.put(from, match);
            st.nextIndex.put(from, match + 1);
            maybeAdvanceCommit(st);
            checkSelfRemoval(st, out); // 滞后投票者经快照追平也可能凑齐Cnew多数派 → 自我移除退位
            maybeFinishJoint(st, out); // 联合配置可能因此提交 → 追加最终Cnew
            if (st.role == Role.LEADER) {
                // learner若经InstallSnapshot（而非AppendEntries）追平，同样应在此触发提升——与
                // onAppendEntriesResponse的成功路径对称，避免提升被推迟到下一轮心跳ack。
                maybePromoteLearner(st, from, out);
                replicateTo(st, from, out); // 安装完成，恢复常规AppendEntries
            }
        }
    }

    /** 快速回退：若leader也有conflictTerm，则退到该term的最后一条之后；否则退到conflictIndex。 */
    private long backtrack(RaftState st, NodeId from, AppendEntriesResponse resp) {
        if (resp.getConflictTerm() > 0) {
            long last = lastIndexOfTerm(resp.getConflictTerm());
            if (last > 0) {
                return last + 1;
            }
            return resp.getConflictIndex();
        }
        if (resp.getConflictIndex() > 0) {
            return resp.getConflictIndex();
        }
        return st.nextIndex.getOrDefault(from, 1L) - 1;
    }

    private long firstIndexOfTerm(long term, long from) {
        long idx = from;
        while (idx > logStorage.firstLogIndex() && logStorage.termAt(idx - 1) == term) {
            idx--;
        }
        return idx;
    }

    private long lastIndexOfTerm(long term) {
        for (long i = logStorage.lastLogIndex(); i >= logStorage.firstLogIndex(); i--) {
            if (logStorage.termAt(i) == term) {
                return i;
            }
        }
        return 0;
    }

    private AppendEntriesResponse appendResp(
            long term, long readContext, boolean success, long conflictIndex, long conflictTerm) {
        return AppendEntriesResponse.newBuilder()
                .setTerm(term)
                .setReadContext(readContext) // 回显请求的read_context（ReadIndex leadership确认）
                .setSuccess(success)
                .setConflictIndex(conflictIndex)
                .setConflictTerm(conflictTerm)
                .setLastLogIndex(logStorage.lastLogIndex())
                .build();
    }

    /** 武装选举计时器，超时取 [min, max) 间的随机值——随机化（jitter）错开各节点的选举，降低split vote概率。 */
    private void armElectionTimer(StepResult out) {
        long span = timing.electionMaxNanos() - timing.electionMinNanos();
        long jitter = span <= 0 ? 0 : (long) (random.nextDouble() * span);
        out.timers.add(StepResult.TimerAction.set(StepResult.TimerType.ELECTION, timing.electionMinNanos() + jitter));
    }
}
