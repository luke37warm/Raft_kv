#include "raft/kv.h"

#include <random>

namespace raft {

// --- Codec -------------------------------------------------------------------

namespace {

void put_u64(std::string& out, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}

bool get_u64(const std::string& s, std::size_t& pos, std::uint64_t& v) {
  if (s.size() - pos < 8) return false;
  v = 0;
  for (int i = 0; i < 8; ++i)
    v |= static_cast<std::uint64_t>(static_cast<unsigned char>(s[pos + i])) << (8 * i);
  pos += 8;
  return true;
}

void put_str(std::string& out, const std::string& str) {
  put_u64(out, str.size());
  out += str;
}

bool get_str(const std::string& s, std::size_t& pos, std::string& out) {
  std::uint64_t n;
  if (!get_u64(s, pos, n)) return false;
  if (n > s.size() - pos) return false;
  out.assign(s, pos, static_cast<std::size_t>(n));
  pos += static_cast<std::size_t>(n);
  return true;
}

}  // namespace

std::string encode_command(const KvCommand& cmd) {
  std::string out;
  out.push_back(static_cast<char>(cmd.op));
  put_u64(out, cmd.client_id);
  put_u64(out, cmd.request_id);
  put_str(out, cmd.key);
  put_str(out, cmd.value);
  return out;
}

std::optional<KvCommand> decode_command(const std::string& bytes) {
  if (bytes.empty()) return std::nullopt;
  auto op = static_cast<std::uint8_t>(bytes[0]);
  if (op < 1 || op > 4) return std::nullopt;
  KvCommand cmd;
  cmd.op = static_cast<OpType>(op);
  std::size_t pos = 1;
  if (!get_u64(bytes, pos, cmd.client_id)) return std::nullopt;
  if (!get_u64(bytes, pos, cmd.request_id)) return std::nullopt;
  if (!get_str(bytes, pos, cmd.key)) return std::nullopt;
  if (!get_str(bytes, pos, cmd.value)) return std::nullopt;
  if (pos != bytes.size()) return std::nullopt;  // trailing garbage
  return cmd;
}

const char* status_name(Status s) {
  switch (s) {
    case Status::Ok: return "Ok";
    case Status::NotFound: return "NotFound";
    case Status::NotLeader: return "NotLeader";
    case Status::Retry: return "Retry";
    case Status::Stale: return "Stale";
    case Status::Timeout: return "Timeout";
  }
  return "?";
}

// --- KvStore -----------------------------------------------------------------

void KvStore::clear() {
  data_.clear();
  sessions_.clear();
  duplicates_ = 0;
}

KvResult KvStore::apply(const KvCommand& cmd) {
  Session& s = sessions_[cmd.client_id];
  // Exactly-once: a client has one request in flight and numbers them 1, 2, 3...
  //  * equal to the last one we executed  -> a retry; replay the saved answer
  //  * lower than the last one            -> a late duplicate of a request the
  //                                          client already moved past; ignore
  if (cmd.request_id == 0 || cmd.request_id < s.last_request) {
    ++duplicates_;
    return KvResult{Status::Stale, "", -1};
  }
  if (cmd.request_id == s.last_request) {
    ++duplicates_;
    return s.last_result;
  }
  KvResult r = execute(cmd);
  s.last_request = cmd.request_id;
  s.last_result = r;
  return r;
}

KvResult KvStore::execute(const KvCommand& cmd) {
  switch (cmd.op) {
    case OpType::Get: {
      auto it = data_.find(cmd.key);
      if (it == data_.end()) return KvResult{Status::NotFound, "", -1};
      return KvResult{Status::Ok, it->second, -1};
    }
    case OpType::Put:
      data_[cmd.key] = cmd.value;
      return KvResult{Status::Ok, "", -1};
    case OpType::Delete:
      return KvResult{data_.erase(cmd.key) > 0 ? Status::Ok : Status::NotFound, "", -1};
    case OpType::Append:
      data_[cmd.key] += cmd.value;
      return KvResult{Status::Ok, "", -1};
  }
  return KvResult{Status::Stale, "", -1};
}

// --- KvServer ----------------------------------------------------------------

KvServer::KvServer(Node& node) : node_(node) {
  node_.on_apply = [this](Index idx, const LogEntry& e) { on_apply(idx, e); };
}

void KvServer::crash() {
  node_.crash();
  store_.clear();    // the in-memory state machine dies with the process
  pending_.clear();  // clients will time out and retry
}

void KvServer::restart() { node_.restart(); }

void KvServer::submit(const KvCommand& cmd, Done done) {
  fail_stale_pending();
  if (!node_.running() || node_.role() != Role::Leader) {
    done(KvResult{Status::NotLeader, "", node_.leader_id()});
    return;
  }

  // Register BEFORE proposing: in a single-node cluster propose() commits and
  // applies synchronously, so on_apply would otherwise run before the request
  // was recorded and the reply would be lost.
  Index idx = node_.last_log_index() + 1;
  auto old = pending_.find(idx);
  if (old != pending_.end()) {  // an overwritten entry from an earlier term
    Done stale = std::move(old->second.done);
    pending_.erase(old);
    stale(KvResult{Status::Retry, "", -1});
  }
  pending_[idx] = Pending{node_.term(), cmd.client_id, cmd.request_id, std::move(done)};

  if (node_.propose(encode_command(cmd)) != idx) {  // lost leadership meanwhile
    auto it = pending_.find(idx);
    if (it != pending_.end()) {
      Done d = std::move(it->second.done);
      pending_.erase(it);
      d(KvResult{Status::NotLeader, "", node_.leader_id()});
    }
  }
}

void KvServer::on_apply(Index idx, const LogEntry& entry) {
  auto cmd = decode_command(entry.command);
  KvResult result{Status::Stale, "", -1};
  if (cmd) result = store_.apply(*cmd);

  auto it = pending_.find(idx);
  if (it != pending_.end()) {
    Pending p = std::move(it->second);
    pending_.erase(it);
    // Only answer with the result if the entry that committed at this index is
    // really the one we proposed. If leadership changed, a different entry may
    // have taken this slot; the client must retry.
    bool mine = cmd && entry.term == p.term && cmd->client_id == p.client_id &&
                cmd->request_id == p.request_id;
    p.done(mine ? result : KvResult{Status::Retry, "", -1});
  }
  fail_stale_pending();
}

// Anything we proposed in an earlier term may or may not end up committed (a
// later leader can still commit it). We cannot know, so tell the client to
// retry. That is always safe: the retry carries the same request id and the
// state machine suppresses duplicates.
void KvServer::fail_stale_pending() {
  for (auto it = pending_.begin(); it != pending_.end();) {
    if (it->second.term != node_.term()) {
      Done d = std::move(it->second.done);
      it = pending_.erase(it);
      d(KvResult{Status::Retry, "", -1});
    } else {
      ++it;
    }
  }
}

// --- KvClient ----------------------------------------------------------------

KvClient::KvClient(std::uint64_t client_id, Simulator& sim, std::vector<KvServer*> servers,
                   ClientConfig cfg)
    : id_(client_id), sim_(sim), servers_(std::move(servers)), cfg_(cfg) {}

void KvClient::put(std::string key, std::string value, Done done) {
  enqueue(OpType::Put, std::move(key), std::move(value), std::move(done));
}
void KvClient::get(std::string key, Done done) {
  enqueue(OpType::Get, std::move(key), "", std::move(done));
}
void KvClient::del(std::string key, Done done) {
  enqueue(OpType::Delete, std::move(key), "", std::move(done));
}
void KvClient::append(std::string key, std::string value, Done done) {
  enqueue(OpType::Append, std::move(key), std::move(value), std::move(done));
}

void KvClient::enqueue(OpType op, std::string key, std::string value, Done done) {
  KvCommand cmd;
  cmd.op = op;
  cmd.key = std::move(key);
  cmd.value = std::move(value);
  cmd.client_id = id_;
  cmd.request_id = next_request_++;
  queue_.push_back(Op{std::move(cmd), std::move(done)});
  if (!active_) start_next();
}

void KvClient::start_next() {
  if (active_ || queue_.empty()) return;
  current_ = std::move(queue_.front());
  queue_.pop_front();
  active_ = true;
  tries_ = 0;
  attempt();
}

bool KvClient::roll_drop() {
  if (cfg_.drop_rate <= 0.0) return false;
  return std::uniform_real_distribution<double>(0.0, 1.0)(sim_.rng()) < cfg_.drop_rate;
}

Time KvClient::pick_delay() {
  return std::uniform_int_distribution<Time>(cfg_.delay_min, cfg_.delay_max)(sim_.rng());
}

void KvClient::attempt() {
  if (cfg_.max_attempts > 0 && tries_ >= cfg_.max_attempts) {
    finish(KvResult{Status::Timeout, "", -1});
    return;
  }
  ++tries_;
  ++attempts_;
  const std::uint64_t my = ++attempt_no_;
  KvServer* server = servers_[target_ % servers_.size()];
  KvCommand cmd = current_.cmd;  // same request id on every retry

  if (!roll_drop()) {
    sim_.schedule(pick_delay(), [this, server, cmd, my]() {
      if (!server->running()) return;  // a dead server never answers
      server->submit(cmd, [this, my, rid = cmd.request_id](const KvResult& r) {
        if (roll_drop()) return;  // the response is lost on the way back
        sim_.schedule(pick_delay(), [this, my, rid, r]() { on_response(rid, my, r); });
      });
    });
  }
  timer_ = sim_.schedule(cfg_.timeout, [this, my]() {
    timer_.reset();
    on_timeout(my);
  });
}

void KvClient::on_response(std::uint64_t request_id, std::uint64_t attempt_no,
                           const KvResult& r) {
  if (!active_ || request_id != current_.cmd.request_id) return;  // an old operation

  switch (r.status) {
    case Status::Ok:
    case Status::NotFound:
      finish(r);  // a final answer, even from an earlier attempt, is valid
      return;
    case Status::NotLeader:
      if (attempt_no != attempt_no_) return;  // superseded by a newer attempt
      cancel_timer();
      if (r.leader_hint >= 0 && static_cast<std::size_t>(r.leader_hint) < servers_.size())
        target_ = static_cast<std::size_t>(r.leader_hint);
      else
        target_ = (target_ + 1) % servers_.size();
      schedule_retry(cfg_.retry_backoff);
      return;
    case Status::Retry:
      if (attempt_no != attempt_no_) return;
      cancel_timer();
      schedule_retry(cfg_.retry_backoff);
      return;
    default:
      return;  // Stale / Timeout are never meaningful for the current request
  }
}

void KvClient::on_timeout(std::uint64_t attempt_no) {
  if (!active_ || attempt_no != attempt_no_) return;
  target_ = (target_ + 1) % servers_.size();  // maybe that server is dead
  attempt();
}

void KvClient::schedule_retry(Time delay) {
  const std::uint64_t rid = current_.cmd.request_id;
  const std::uint64_t at = attempt_no_;
  sim_.schedule(delay, [this, rid, at]() {
    if (active_ && rid == current_.cmd.request_id && at == attempt_no_) attempt();
  });
}

void KvClient::cancel_timer() {
  if (timer_) {
    sim_.cancel(*timer_);
    timer_.reset();
  }
}

void KvClient::finish(const KvResult& r) {
  cancel_timer();
  active_ = false;
  Done d = std::move(current_.done);
  if (d) d(r);
  if (!active_) start_next();  // the callback may already have started an op
}

}  // namespace raft