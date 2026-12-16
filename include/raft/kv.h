#pragma once
// The key-value layer that sits on top of Raft (milestone 4).
//
//   KvClient --request--> KvServer --propose--> Node (Raft log)
//                            ^                        |
//                            |        committed       v
//                            +------ KvStore <--- on_apply
//
// * KvCommand / encode / decode: what goes into a Raft log entry.
// * KvStore:  the deterministic state machine every replica runs, including
//             the per-client session table that makes retries safe.
// * KvServer: one per Raft node. Accepts client requests, proposes them, and
//             answers once the entry commits.
// * KvClient: finds the leader, retries on loss or leader change, and keeps
//             the same request id across retries so the cluster can recognise
//             duplicates.

#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "raft/node.h"
#include "raft/sim.h"
#include "raft/types.h"

namespace raft {

enum class OpType : std::uint8_t { Get = 1, Put = 2, Delete = 3, Append = 4 };

struct KvCommand {
  OpType op = OpType::Get;
  std::string key;
  std::string value;          // Put / Append
  std::uint64_t client_id = 0;
  std::uint64_t request_id = 0;  // starts at 1; one outstanding request per client
};

// Binary-safe encoding (keys and values may contain any bytes). The result is
// never empty, so it can never collide with Raft's empty no-op entries.
std::string encode_command(const KvCommand& cmd);
std::optional<KvCommand> decode_command(const std::string& bytes);

enum class Status {
  Ok,         // done (for Get: key found, value returned)
  NotFound,   // Get or Delete on a missing key
  NotLeader,  // this server is not the leader; see leader_hint
  Retry,      // leadership was lost before the command committed; try again
  Stale,      // request id older than the client's latest: a dead duplicate
  Timeout,    // client gave up (client side only)
};
const char* status_name(Status s);

struct KvResult {
  Status status = Status::Ok;
  std::string value;
  NodeId leader_hint = -1;  // for NotLeader: who we think leads, or -1
};

// --- State machine -----------------------------------------------------------

class KvStore {
 public:
  // Apply a committed command. Deterministic, and idempotent per
  // (client_id, request_id): a request already executed is answered from the
  // session table instead of being executed again.
  KvResult apply(const KvCommand& cmd);

  void clear();
  const std::map<std::string, std::string>& data() const { return data_; }
  std::uint64_t duplicates_suppressed() const { return duplicates_; }

 private:
  KvResult execute(const KvCommand& cmd);

  struct Session {
    std::uint64_t last_request = 0;
    KvResult last_result;
  };
  std::map<std::string, std::string> data_;
  std::map<std::uint64_t, Session> sessions_;
  std::uint64_t duplicates_ = 0;
};

// --- Server ------------------------------------------------------------------

class KvServer {
 public:
  using Done = std::function<void(const KvResult&)>;

  // Installs itself as the node's state machine (node.on_apply). Not movable:
  // the node holds a pointer back to it.
  explicit KvServer(Node& node);
  KvServer(const KvServer&) = delete;
  KvServer& operator=(const KvServer&) = delete;

  // Handle one client request. `done` is called exactly once, unless this
  // server crashes first (then the client's timeout takes over).
  void submit(const KvCommand& cmd, Done done);

  // Crash loses the in-memory store and all pending requests; restart makes
  // the node replay its log into a fresh store as commits are re-learned.
  void crash();
  void restart();

  Node& node() { return node_; }
  bool running() const { return node_.running(); }
  const KvStore& store() const { return store_; }

 private:
  void on_apply(Index idx, const LogEntry& entry);
  void fail_stale_pending();

  struct Pending {
    Term term;  // the term in which we appended it
    std::uint64_t client_id;
    std::uint64_t request_id;
    Done done;
  };

  Node& node_;
  KvStore store_;
  std::map<Index, Pending> pending_;  // keyed by the log index we proposed at
};

// --- Client ------------------------------------------------------------------

struct ClientConfig {
  Time delay_min = 1000;          // one-way client<->server latency, virtual us
  Time delay_max = 5000;
  Time timeout = 300 * 1000;      // per attempt
  Time retry_backoff = 20 * 1000; // pause before retrying after a redirect
  double drop_rate = 0.0;         // applied to requests and to responses
  std::size_t max_attempts = 0;   // 0 = retry forever
};

class KvClient {
 public:
  using Done = std::function<void(const KvResult&)>;

  KvClient(std::uint64_t client_id, Simulator& sim, std::vector<KvServer*> servers,
           ClientConfig cfg = ClientConfig());

  // Operations are queued and run one at a time, in order.
  void put(std::string key, std::string value, Done done);
  void get(std::string key, Done done);
  void del(std::string key, Done done);
  void append(std::string key, std::string value, Done done);

  void set_target(std::size_t server_index) { target_ = server_index; }
  ClientConfig& config() { return cfg_; }
  std::size_t attempts() const { return attempts_; }  // total requests sent
  bool idle() const { return !active_ && queue_.empty(); }

 private:
  struct Op {
    KvCommand cmd;
    Done done;
  };

  void enqueue(OpType op, std::string key, std::string value, Done done);
  void start_next();
  void attempt();
  void on_response(std::uint64_t request_id, std::uint64_t attempt_no, const KvResult& r);
  void on_timeout(std::uint64_t attempt_no);
  void schedule_retry(Time delay);
  void cancel_timer();
  void finish(const KvResult& r);
  bool roll_drop();
  Time pick_delay();

  std::uint64_t id_;
  Simulator& sim_;
  std::vector<KvServer*> servers_;
  ClientConfig cfg_;

  std::deque<Op> queue_;
  bool active_ = false;
  Op current_;
  std::uint64_t next_request_ = 1;
  std::uint64_t attempt_no_ = 0;  // identifies the newest attempt of current_
  std::size_t tries_ = 0;         // attempts spent on current_
  std::size_t target_ = 0;
  std::optional<Simulator::TimerId> timer_;
  std::size_t attempts_ = 0;
};

}  // namespace raft