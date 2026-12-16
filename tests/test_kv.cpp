#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "check.h"
#include "cluster.h"
#include "raft/kv.h"

using namespace raft;

namespace {

KvCommand make_cmd(OpType op, std::string key, std::string value, std::uint64_t client,
                   std::uint64_t request) {
  KvCommand c;
  c.op = op;
  c.key = std::move(key);
  c.value = std::move(value);
  c.client_id = client;
  c.request_id = request;
  return c;
}

// ---------------------------------------------------------------------------
// Codec
// ---------------------------------------------------------------------------

bool same(const KvCommand& a, const KvCommand& b) {
  return a.op == b.op && a.key == b.key && a.value == b.value &&
         a.client_id == b.client_id && a.request_id == b.request_id;
}

void test_codec_roundtrip() {
  std::vector<KvCommand> cases = {
      make_cmd(OpType::Put, "name", "value", 1, 1),
      make_cmd(OpType::Get, "k", "", 7, 42),
      make_cmd(OpType::Put, "", "", 1, 1),  // empty key and value
      make_cmd(OpType::Append, std::string("a\0b\n\xff", 5), std::string("\0\0", 2), 3, 4),
      make_cmd(OpType::Delete, "k", "", UINT64_MAX, UINT64_MAX),
      make_cmd(OpType::Put, std::string(1000, 'k'), std::string(100000, 'v'), 2, 2),
  };
  for (const auto& c : cases) {
    std::string bytes = encode_command(c);
    CHECK(!bytes.empty());  // empty is reserved for Raft's no-op entries
    auto back = decode_command(bytes);
    CHECK(back.has_value());
    if (back) CHECK(same(*back, c));
  }
}

void test_codec_rejects_garbage() {
  CHECK(!decode_command("").has_value());
  std::string good = encode_command(make_cmd(OpType::Put, "key", "value", 1, 1));
  CHECK(decode_command(good).has_value());

  for (std::size_t len = 0; len < good.size(); ++len)  // every truncation
    CHECK(!decode_command(good.substr(0, len)).has_value());

  CHECK(!decode_command(good + "x").has_value());  // trailing byte

  std::string bad_op = good;
  bad_op[0] = 0;
  CHECK(!decode_command(bad_op).has_value());
  bad_op[0] = 9;
  CHECK(!decode_command(bad_op).has_value());

  // A key length far larger than the buffer must be rejected, not allocated.
  std::string huge = good;
  for (int i = 0; i < 8; ++i) huge[17 + i] = static_cast<char>(0xff);
  CHECK(!decode_command(huge).has_value());
}

// ---------------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------------

void test_store_basic_operations() {
  KvStore s;
  std::uint64_t r = 0;
  auto run = [&](OpType op, const char* k, const char* v) {
    return s.apply(make_cmd(op, k, v, 1, ++r));
  };
  CHECK(run(OpType::Put, "a", "1").status == Status::Ok);
  auto g = run(OpType::Get, "a", "");
  CHECK(g.status == Status::Ok && g.value == "1");
  CHECK(run(OpType::Get, "b", "").status == Status::NotFound);
  CHECK(run(OpType::Append, "a", "2").status == Status::Ok);
  CHECK(run(OpType::Get, "a", "").value == "12");
  CHECK(run(OpType::Append, "fresh", "x").status == Status::Ok);  // append creates
  CHECK(run(OpType::Get, "fresh", "").value == "x");
  CHECK(run(OpType::Delete, "a", "").status == Status::Ok);
  CHECK(run(OpType::Delete, "a", "").status == Status::NotFound);
  CHECK(run(OpType::Get, "a", "").status == Status::NotFound);
  CHECK(run(OpType::Put, "a", "again").status == Status::Ok);
  CHECK(run(OpType::Get, "a", "").value == "again");
}

void test_store_suppresses_duplicates() {
  KvStore s;
  CHECK(s.apply(make_cmd(OpType::Append, "k", "x", 1, 1)).status == Status::Ok);
  // The same request committed a second time (a retry that landed in the log
  // twice). It must not run again.
  CHECK(s.apply(make_cmd(OpType::Append, "k", "x", 1, 1)).status == Status::Ok);
  CHECK(s.data().at("k") == "x");
  CHECK(s.duplicates_suppressed() == 1);

  // The saved answer is replayed, even for reads.
  s.apply(make_cmd(OpType::Get, "k", "", 1, 2));
  s.apply(make_cmd(OpType::Put, "k", "changed", 2, 1));  // another client writes
  auto replay = s.apply(make_cmd(OpType::Get, "k", "", 1, 2));
  CHECK(replay.status == Status::Ok && replay.value == "x");

  // A late duplicate of a request the client already moved past is dead.
  auto stale = s.apply(make_cmd(OpType::Append, "k", "x", 1, 1));
  CHECK(stale.status == Status::Stale);
  CHECK(s.data().at("k") == "changed");

  // Clients are independent; request id 0 is never valid.
  CHECK(s.apply(make_cmd(OpType::Put, "other", "v", 3, 1)).status == Status::Ok);
  CHECK(s.apply(make_cmd(OpType::Put, "zero", "v", 4, 0)).status == Status::Stale);
  CHECK(s.data().count("zero") == 0);
}

// ---------------------------------------------------------------------------
// Whole-cluster harness
// ---------------------------------------------------------------------------

struct KvCluster {
  Cluster c;
  std::vector<std::unique_ptr<KvServer>> servers;
  std::vector<std::unique_ptr<KvClient>> clients;

  KvCluster(std::uint64_t seed, int n) : c(seed, n) {
    for (int i = 0; i < n; ++i) servers.push_back(std::make_unique<KvServer>(*c.nodes[i]));
  }

  KvClient& add_client(std::uint64_t id, ClientConfig cfg = ClientConfig()) {
    std::vector<KvServer*> ptrs;
    for (auto& s : servers) ptrs.push_back(s.get());
    clients.push_back(std::make_unique<KvClient>(id, c.sim, ptrs, cfg));
    return *clients.back();
  }

  void crash(int i) {
    servers[i]->crash();
    c.net.set_node_up(i, false);
  }
  void restart(int i) {
    c.net.set_node_up(i, true);
    servers[i]->restart();
  }

  void run(Time d, Time step = 20 * kMs) { c.run(d, step); }

  bool run_until(const std::function<bool()>& pred, Time max, Time step = 10 * kMs) {
    for (Time t = 0; t < max; t += step) {
      if (pred()) return true;
      c.run(step, step);
    }
    return pred();
  }

  bool stores_equal() const {
    for (std::size_t i = 1; i < servers.size(); ++i)
      if (servers[i]->store().data() != servers[0]->store().data()) return false;
    return true;
  }

  std::uint64_t duplicates() const {
    std::uint64_t d = 0;
    for (const auto& s : servers) d += s->store().duplicates_suppressed();
    return d;
  }
};

struct Waiter {
  KvResult r{Status::Timeout, "", -1};
  bool done = false;
};

// Start one client operation and run the simulation until it completes.
KvResult run_op(KvCluster& k, const std::function<void(KvClient::Done)>& start,
                Time max = 60 * kSec) {
  auto w = std::make_shared<Waiter>();
  start([w](const KvResult& r) {
    w->r = r;
    w->done = true;
  });
  k.run_until([&] { return w->done; }, max);
  return w->r;  // still Timeout if it never finished
}

KvResult put(KvCluster& k, KvClient& c, std::string key, std::string val) {
  return run_op(k, [&](KvClient::Done d) { c.put(key, val, std::move(d)); });
}
KvResult get(KvCluster& k, KvClient& c, std::string key) {
  return run_op(k, [&](KvClient::Done d) { c.get(key, std::move(d)); });
}
KvResult del(KvCluster& k, KvClient& c, std::string key) {
  return run_op(k, [&](KvClient::Done d) { c.del(key, std::move(d)); });
}
KvResult append(KvCluster& k, KvClient& c, std::string key, std::string val) {
  return run_op(k, [&](KvClient::Done d) { c.append(key, val, std::move(d)); });
}

std::string token(int client, int i) {
  return "c" + std::to_string(client) + ":" + std::to_string(i) + ";";
}

// True if `v` is made of exactly `per_client` tokens from each of clients
// 1..n, each token once, and each client's tokens in the order it issued them.
bool verify_tokens(const std::string& v, int nclients, int per_client) {
  std::vector<int> next(nclients + 1, 0);
  int count = 0;
  std::size_t pos = 0;
  while (pos < v.size()) {
    std::size_t semi = v.find(';', pos);
    if (semi == std::string::npos) return false;
    std::string tok = v.substr(pos, semi - pos);
    pos = semi + 1;
    std::size_t colon = tok.find(':');
    if (tok.size() < 4 || tok[0] != 'c' || colon == std::string::npos) return false;
    int id = std::stoi(tok.substr(1, colon - 1));
    int i = std::stoi(tok.substr(colon + 1));
    if (id < 1 || id > nclients || i != next[id]) return false;
    ++next[id];
    ++count;
  }
  return count == nclients * per_client;
}

// ---------------------------------------------------------------------------
// Cluster tests
// ---------------------------------------------------------------------------

void test_single_node_kv() {
  KvCluster k(1, 1);
  KvClient& cl = k.add_client(1);
  k.run(1 * kSec);
  CHECK(put(k, cl, "a", "1").status == Status::Ok);
  auto g = get(k, cl, "a");
  CHECK(g.status == Status::Ok && g.value == "1");
  CHECK(get(k, cl, "b").status == Status::NotFound);
  CHECK(del(k, cl, "a").status == Status::Ok);
  CHECK(get(k, cl, "a").status == Status::NotFound);
  CHECK(append(k, cl, "z", "x").status == Status::Ok);
  CHECK(append(k, cl, "z", "y").status == Status::Ok);
  CHECK(get(k, cl, "z").value == "xy");
}

void test_operations_on_three_nodes() {
  KvCluster k(2, 3);
  KvClient& cl = k.add_client(1);
  k.run(2 * kSec);
  CHECK(put(k, cl, "city", "gwalior").status == Status::Ok);
  CHECK(get(k, cl, "city").value == "gwalior");
  CHECK(put(k, cl, "city", "delhi").status == Status::Ok);
  CHECK(get(k, cl, "city").value == "delhi");
  CHECK(append(k, cl, "city", "!").status == Status::Ok);
  CHECK(get(k, cl, "city").value == "delhi!");
  CHECK(del(k, cl, "city").status == Status::Ok);
  CHECK(get(k, cl, "city").status == Status::NotFound);
  CHECK(k.c.violations.empty());
}

void test_client_is_redirected_to_leader() {
  KvCluster k(3, 3);
  KvClient& cl = k.add_client(1);
  k.run(2 * kSec);
  NodeId leader = k.c.leader();
  CHECK(leader >= 0);
  if (leader < 0) return;
  cl.set_target(static_cast<std::size_t>((leader + 1) % 3));  // start at a follower
  CHECK(get(k, cl, "missing").status == Status::NotFound);  // a real answer
  CHECK(cl.attempts() >= 2);  // first try was bounced
}

void test_replicas_converge() {
  KvCluster k(4, 5);
  KvClient& cl = k.add_client(1);
  k.run(2 * kSec);
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 30; ++i) {
    std::string key = "key" + std::to_string(i % 12);
    std::string val = "v" + std::to_string(i);
    CHECK(put(k, cl, key, val).status == Status::Ok);
    expected[key] = val;
  }
  k.run(2 * kSec);
  for (const auto& s : k.servers) CHECK(s->store().data() == expected);
}

void test_state_rebuilt_after_full_restart() {
  KvCluster k(5, 3);
  KvClient& cl = k.add_client(1);
  k.run(2 * kSec);
  for (int i = 0; i < 5; ++i)
    CHECK(put(k, cl, "k" + std::to_string(i), "v" + std::to_string(i)).status == Status::Ok);
  CHECK(append(k, cl, "k0", "+").status == Status::Ok);

  for (int i = 0; i < 3; ++i) k.crash(i);  // every process dies; only logs survive
  for (int i = 0; i < 3; ++i) k.restart(i);

  auto g = get(k, cl, "k3");
  CHECK(g.status == Status::Ok && g.value == "v3");
  CHECK(get(k, cl, "k0").value == "v0+");
  CHECK(k.c.violations.empty());
}

void test_exactly_once_under_message_loss() {
  KvCluster k(6, 3);
  ClientConfig cfg;
  cfg.drop_rate = 0.3;  // 30% of requests AND responses vanish
  KvClient& cl = k.add_client(1, cfg);
  k.run(2 * kSec);

  std::string expected;
  for (int i = 0; i < 40; ++i) {
    CHECK(append(k, cl, "log", token(1, i)).status == Status::Ok);
    expected += token(1, i);
  }
  auto g = get(k, cl, "log");
  CHECK(g.status == Status::Ok);
  CHECK(g.value == expected);        // every append exactly once, in order
  CHECK(cl.attempts() > 40);         // retries really happened...
  CHECK(k.duplicates() > 0);         // ...and duplicates reached the log and were suppressed
  CHECK(k.c.violations.empty());
}

void test_stale_leader_cannot_serve_reads() {
  KvCluster k(7, 5);
  KvClient& writer = k.add_client(1);
  k.run(2 * kSec);
  NodeId old_leader = k.c.leader();
  CHECK(old_leader >= 0);
  if (old_leader < 0) return;
  CHECK(put(k, writer, "k", "old").status == Status::Ok);
  k.run(500 * kMs);

  // Strand the leader on its own. It still believes it is the leader.
  std::vector<NodeId> others;
  for (int i = 0; i < 5; ++i)
    if (i != old_leader) others.push_back(i);
  k.c.net.partition({{old_leader}, others});

  // Two reads sent straight to it must not be answered from its stale state.
  // They occupy log slots N and N+1 on the stranded leader. Later the new
  // leader fills slot N with its no-op and slot N+1 with a real client write,
  // so both ways a slot can be taken over get exercised.
  struct Seen {
    bool fired = false;
    Status status = Status::Ok;
    std::string value;
  };
  auto first = std::make_shared<Seen>();
  auto second = std::make_shared<Seen>();
  auto record = [](std::shared_ptr<Seen> s) {
    return [s](const KvResult& r) {
      s->fired = true;
      s->status = r.status;
      s->value = r.value;
    };
  };
  k.servers[old_leader]->submit(make_cmd(OpType::Get, "k", "", 99, 1), record(first));
  k.servers[old_leader]->submit(make_cmd(OpType::Get, "k", "", 99, 2), record(second));
  k.run(2 * kSec);
  CHECK(!first->fired && !second->fired);  // they cannot commit, so they stay silent

  // Meanwhile the majority moves on and accepts a new value.
  NodeId new_leader = -1;
  for (NodeId l : k.c.leaders())
    if (l != old_leader) new_leader = l;
  CHECK(new_leader >= 0);
  if (new_leader < 0) return;
  KvClient& w2 = k.add_client(2);
  w2.set_target(static_cast<std::size_t>(new_leader));
  CHECK(put(k, w2, "k", "new").status == Status::Ok);

  // A client that goes to the stale leader first still gets the NEW value.
  KvClient& reader = k.add_client(3);
  reader.set_target(static_cast<std::size_t>(old_leader));
  auto g = get(k, reader, "k");
  CHECK(g.status == Status::Ok);
  CHECK(g.value == "new");
  CHECK(reader.attempts() >= 2);  // it had to give up on the stale leader first

  // After the partition heals, the stranded requests are told to retry. They
  // are never answered with the old value, nor with the result of whatever
  // other command ended up in their log slot.
  k.c.net.heal();
  k.run(3 * kSec);
  CHECK(first->fired && second->fired);
  CHECK(first->status == Status::Retry);
  CHECK(second->status == Status::Retry);
  CHECK(first->value != "old" && second->value != "old");
  CHECK(k.c.violations.empty());
}

void test_leader_crash_during_appends() {
  KvCluster k(8, 5);
  KvClient& cl = k.add_client(1);
  k.run(2 * kSec);

  const int kOps = 30;
  int next = 0;
  int failed = 0;
  std::function<void()> go = [&]() {
    if (next >= kOps) return;
    int i = next++;
    cl.append("log", token(1, i), [&](const KvResult& r) {
      if (r.status != Status::Ok) ++failed;
      go();
    });
  };
  go();

  // Kill the leader once a third of the appends have been issued, so the
  // crash lands in the middle of the workload, then bring it back later.
  NodeId crashed = -1;
  Time crash_at = 0;
  for (Time t = 0; t < 120 * kSec && !(next >= kOps && cl.idle()); t += 10 * kMs) {
    if (crashed < 0 && next >= kOps / 3) {
      crashed = k.c.leader();
      if (crashed >= 0) {
        k.crash(crashed);
        crash_at = t;
      }
    }
    if (crashed >= 0 && t == crash_at + 3 * kSec) k.restart(crashed);
    k.run(10 * kMs, 10 * kMs);
  }
  if (crashed >= 0 && !k.c.nodes[crashed]->running()) k.restart(crashed);
  CHECK(crashed >= 0);
  CHECK(next == kOps && cl.idle());
  CHECK(failed == 0);

  auto g = get(k, cl, "log");
  CHECK(g.status == Status::Ok);
  CHECK(verify_tokens(g.value, 1, kOps));  // none lost, none doubled, in order
  k.run(2 * kSec);
  CHECK(k.stores_equal());
  CHECK(k.c.violations.empty());
}

void test_client_gives_up_without_quorum() {
  KvCluster k(9, 3);
  ClientConfig cfg;
  cfg.max_attempts = 4;
  KvClient& cl = k.add_client(1, cfg);
  k.run(2 * kSec);
  NodeId leader = k.c.leader();
  CHECK(leader >= 0);
  if (leader < 0) return;
  // Leave a single follower alive: it can never become leader.
  k.crash(leader);
  k.crash((leader + 1) % 3);

  CHECK(put(k, cl, "x", "never").status == Status::Timeout);

  k.restart(leader);
  k.restart((leader + 1) % 3);
  ClientConfig patient;
  KvClient& cl2 = k.add_client(2, patient);
  CHECK(get(k, cl2, "x").status == Status::NotFound);  // it was never committed
}

void test_many_clients_share_a_key() {
  KvCluster k(10, 5);
  ClientConfig cfg;
  cfg.drop_rate = 0.1;
  const int kClients = 4, kOps = 15;
  std::vector<KvClient*> cls;
  for (int id = 1; id <= kClients; ++id) cls.push_back(&k.add_client(id, cfg));
  k.run(2 * kSec);

  int finished = 0;
  std::vector<std::function<void(int)>> chain(kClients);
  for (int ci = 0; ci < kClients; ++ci) {
    chain[ci] = [&, ci](int i) {
      if (i >= kOps) {
        ++finished;
        return;
      }
      cls[ci]->append("log", token(ci + 1, i),
                      [&, ci, i](const KvResult&) { chain[ci](i + 1); });
    };
  }
  for (int ci = 0; ci < kClients; ++ci) chain[ci](0);

  CHECK(k.run_until([&] { return finished == kClients; }, 60 * kSec));
  auto g = get(k, *cls[0], "log");
  CHECK(verify_tokens(g.value, kClients, kOps));
  k.run(2 * kSec);
  CHECK(k.stores_equal());
}

// ---------------------------------------------------------------------------
// Chaos: crashes, partitions, loss and duplication while three clients append
// to one shared key. Afterwards every append must be present exactly once, in
// each client's own order, and every replica must hold the same data.
// ---------------------------------------------------------------------------

void test_chaos_exactly_once() {
  int bad_seeds = 0;
  for (std::uint64_t seed = 1; seed <= 20; ++seed) {
    KvCluster k(seed, 5);
    k.c.net.set_delay(1 * kMs, 20 * kMs);
    k.c.net.set_drop_rate(0.1);
    k.c.net.set_duplicate_rate(0.1);

    ClientConfig cfg;
    cfg.drop_rate = 0.1;
    const int kClients = 3, kOps = 20;
    std::vector<KvClient*> cls;
    for (int id = 1; id <= kClients; ++id) cls.push_back(&k.add_client(id, cfg));

    int finished = 0, not_ok = 0;
    std::vector<std::function<void(int)>> chain(kClients);
    for (int ci = 0; ci < kClients; ++ci) {
      chain[ci] = [&, ci](int i) {
        if (i >= kOps) {
          ++finished;
          return;
        }
        cls[ci]->append("log", token(ci + 1, i), [&, ci, i](const KvResult& r) {
          if (r.status != Status::Ok) ++not_ok;
          chain[ci](i + 1);
        });
      };
    }
    for (int ci = 0; ci < kClients; ++ci) chain[ci](0);

    auto& rng = k.c.sim.rng();
    for (int round = 0; round < 60; ++round) {
      k.run(100 * kMs);
      int victim = static_cast<int>(rng() % 5);
      switch (rng() % 4) {
        case 0:
          if (k.c.nodes[victim]->running()) k.crash(victim);
          break;
        case 1:
          if (!k.c.nodes[victim]->running()) k.restart(victim);
          break;
        case 2: {
          std::vector<NodeId> a, b;
          for (int i = 0; i < 5; ++i) (rng() % 2 ? a : b).push_back(i);
          k.c.net.partition({a, b});
          break;
        }
        case 3:
          k.c.net.heal();
          break;
      }
    }

    // End the chaos; the clients keep retrying and must now finish.
    k.c.net.heal();
    k.c.net.set_drop_rate(0.0);
    k.c.net.set_duplicate_rate(0.0);
    for (auto* cl : cls) cl->config().drop_rate = 0.0;
    for (int i = 0; i < 5; ++i)
      if (!k.c.nodes[i]->running()) k.restart(i);

    bool all_done = k.run_until([&] { return finished == kClients; }, 120 * kSec, 100 * kMs);
    k.run(3 * kSec, 100 * kMs);

    bool ok = all_done && not_ok == 0 && k.c.violations.empty() && k.c.election_safe() &&
              k.stores_equal();
    if (ok) {
      auto g = get(k, *cls[0], "log");
      ok = g.status == Status::Ok && verify_tokens(g.value, kClients, kOps);
    }
    if (!ok) {
      ++bad_seeds;
      std::fprintf(stderr, "  kv chaos seed %llu failed (done=%d not_ok=%d)\n",
                   (unsigned long long)seed, (int)all_done, not_ok);
      k.c.print_violations();
    }
  }
  CHECK(bad_seeds == 0);
}

}  // namespace

int main() {
  const TestCase tests[] = {
      {"codec: roundtrip incl. binary data", test_codec_roundtrip},
      {"codec: rejects garbage", test_codec_rejects_garbage},
      {"store: basic operations", test_store_basic_operations},
      {"store: suppresses duplicates", test_store_suppresses_duplicates},
      {"kv: single node", test_single_node_kv},
      {"kv: operations on three nodes", test_operations_on_three_nodes},
      {"kv: client is redirected to the leader", test_client_is_redirected_to_leader},
      {"kv: replicas converge", test_replicas_converge},
      {"kv: state rebuilt after full restart", test_state_rebuilt_after_full_restart},
      {"kv: exactly-once under message loss", test_exactly_once_under_message_loss},
      {"kv: stale leader cannot serve reads", test_stale_leader_cannot_serve_reads},
      {"kv: leader crash during appends", test_leader_crash_during_appends},
      {"kv: client gives up without quorum", test_client_gives_up_without_quorum},
      {"kv: many clients share a key", test_many_clients_share_a_key},
      {"chaos: exactly-once appends (20 seeds)", test_chaos_exactly_once},
  };
  return run_tests(tests, sizeof(tests) / sizeof(tests[0]));
}