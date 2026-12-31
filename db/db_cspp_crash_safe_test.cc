//  Copyright (c) 2026-present, Topling Inc.
//  Crash-safe leftover recover: Convert + WAL tail, sync-point injection.

#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <typeinfo>
#include <vector>

#include <topling/side_plugin_factory.h>
#include <topling/builtin_table_factory.h>

#include <terark/fsa/cspptrie.inl>
#include <terark/fsa/dfa_mmap_header.hpp>
#include <terark/offset_skiplist.hpp>
#include <terark/util/crc.hpp>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/pre_release_callback.h"
#include "db/version_set.h"
#include "file/filename.h"
#include "file/file_util.h"
#include "file/sequence_file_reader.h"
#include "file/writable_file_writer.h"
#include "port/port.h"
#include "port/stack_trace.h"
#include "rocksdb/io_status.h"
#include "rocksdb/convenience.h"
#include "rocksdb/statistics.h"
#include "rocksdb/sst_file_reader.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "rocksdb/wal_filter.h"
#include "table/format.h"
#include "table/get_context.h"
#include "table/sst_file_dumper.h"
#include "table/table_builder.h"
#include "table/table_reader.h"
#include "table/top_table_reader.h"
#include "util/coding.h"
#include "utilities/merge_operators.h"
#include "utilities/fault_injection_fs.h"
#include "test_util/sync_point.h"
#include "test_util/testutil.h"

namespace ROCKSDB_NAMESPACE {

extern MemTableRepFactory* NewCSPPMemTabForPlain(const std::string&);
std::shared_ptr<MemTableRepFactory> EasyNewMemTableRep(Slice cls, Slice js);

namespace {

struct PublishedSeqOnDisk {
  uint64_t magic = 0;
  uint32_t version = 0;
  uint32_t header_size = 0;
  uint32_t wal_offset_kind = 0;
  uint32_t kind_since_wal = 0;
  uint64_t generation = 0;
  uint64_t pubseq = 0;
  uint64_t wal_number = 0;
  uint64_t wal_offset = 0;
  uint64_t padding = 0;
};

void SetupCspp(Options* options, bool file_mmap) {
  const char* js = file_mmap
                       ? R"({"mem_cap":16777216,"convert_to_sst":"kFileMmap"})"
                       : R"({"mem_cap":16777216,"convert_to_sst":"kDontConvert"})";
  options->memtable_factory.reset(NewCSPPMemTabForPlain(js));
  const SidePluginRepo repo;
  options->table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
      "CSPPMemTabTable", json::parse(js), repo);
}

void SetupOsl(Options* options, bool file_mmap) {
  const char* js = file_mmap
                       ? R"({"mem_cap":16777216,"convert_to_sst":"kFileMmap"})"
                       : R"({"mem_cap":16777216,"convert_to_sst":"kDontConvert"})";
  options->memtable_factory = EasyNewMemTableRep("OffsetSkipList", js);
  const SidePluginRepo repo;
  options->table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
      "OffsetSkipListTable", json::parse(js), repo);
}

Options BaseCrashSafeOptions(const std::string& dbname, bool recover,
                             bool log_index) {
  Options options;
  options.create_if_missing = true;
  options.error_if_exists = false;
  options.memtable_crash_safe_recover = recover;
  options.memtable_as_log_index = log_index;
  options.avoid_flush_during_shutdown = false;
  options.avoid_flush_during_recovery = true;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 64 << 20;
  options.max_write_buffer_number = 8;
  options.level0_file_num_compaction_trigger = 1 << 20;
  options.env = Env::Default();
  options.wal_dir = dbname;
  SetupCspp(&options, true);
  return options;
}

std::vector<std::string> ListLeftovers(const Options& options,
                                       const std::string& dir) {
  std::vector<std::string> leftovers;
  Env* env = options.env ? options.env : Env::Default();
  std::string current;
  Status s = env->FileExists(CurrentFileName(dir));
  if (s.IsNotFound()) return leftovers;
  EXPECT_OK(s);
  if (!s.ok()) return leftovers;
  s = ReadFileToString(env, CurrentFileName(dir), &current);
  if (!s.ok()) {
    ADD_FAILURE() << s.ToString();
    return leftovers;
  }
  EXPECT_FALSE(current.empty());
  if (current.empty()) return leftovers;
  if (current.back() == '\n') current.pop_back();
  const std::string manifest = dir + "/" + current;
  std::unique_ptr<FSSequentialFile> file;
  s = env->GetFileSystem()->NewSequentialFile(manifest, FileOptions(), &file,
                                             nullptr);
  EXPECT_OK(s);
  if (!s.ok()) return leftovers;
  struct Reporter : log::Reader::Reporter {
    void Corruption(size_t, const Status& status) override {
      ADD_FAILURE() << status.ToString();
    }
  } reporter;
  auto input = std::make_unique<SequentialFileReader>(std::move(file), manifest);
  log::Reader reader(nullptr, std::move(input), &reporter, true, 0);
  bool raw = false;
  EXPECT_OK(log::Reader::IsMemTableAsLogIndexFile(*env->GetFileSystem(), manifest, &raw));
  if (raw) reader.InitSetMemTableAsLogIndex(*env->GetFileSystem());
  std::map<uint32_t, std::set<uint64_t>> registered;
  auto apply = [&](const VersionEdit& edit) {
    const uint32_t cf = edit.GetColumnFamily();
    if (edit.IsColumnFamilyDrop()) {
      registered.erase(cf);
      return;
    }
    for (uint64_t number : edit.GetMemTableFileDeletions()) {
      registered[cf].erase(number);
    }
    for (uint64_t number : edit.GetMemTableFileAdditions()) {
      registered[cf].insert(number);
    }
  };
  AtomicGroupReadBuffer group;
  Slice record;
  std::string scratch;
  while (reader.ReadRecord(&record, &scratch)) {
    VersionEdit edit;
    s = edit.DecodeFrom(record);
    EXPECT_OK(s);
    if (!s.ok()) break;
    s = group.AddEdit(&edit);
    EXPECT_OK(s);
    if (!s.ok()) break;
    if (!edit.IsInAtomicGroup()) {
      apply(edit);
    } else if (group.IsFull()) {
      for (const auto& member : group.replay_buffer()) apply(member);
      group.Clear();
    }
  }
  const std::string path = !options.cf_paths.empty()
                               ? options.cf_paths[0].path
                               : !options.db_paths.empty()
                                     ? options.db_paths[0].path
                                     : dir;
  for (const auto& cf : registered) {
    for (uint64_t number : cf.second) {
      leftovers.push_back(MakeTableFileName(path, number));
    }
  }
  return leftovers;
}

// Whether the current MANIFEST has a record that RocksDB does not know.
bool ManifestHasMemTableTags(Env* env, const std::string& dir) {
  std::string current;
  EXPECT_OK(ReadFileToString(env, CurrentFileName(dir), &current));
  if (!current.empty() && current.back() == '\n') current.pop_back();
  const std::string manifest = dir + "/" + current;
  const auto& fs = env->GetFileSystem();
  std::unique_ptr<FSSequentialFile> file;
  EXPECT_OK(fs->NewSequentialFile(manifest, FileOptions(), &file, nullptr));
  log::Reader reader(
      nullptr, std::make_unique<SequentialFileReader>(std::move(file), manifest),
      nullptr, true, 0);
  bool raw = false;
  EXPECT_OK(log::Reader::IsMemTableAsLogIndexFile(*fs, manifest, &raw));
  if (raw) reader.InitSetMemTableAsLogIndex(*fs);
  Slice record;
  std::string scratch;
  int records = 0;
  bool found = false;
  while (reader.ReadRecord(&record, &scratch)) {
    VersionEdit edit;
    EXPECT_OK(edit.DecodeFrom(record));
    found |= edit.HasMemTableFileTracking() ||
             !edit.GetMemTableFileAdditions().empty() ||
             !edit.GetMemTableFileDeletions().empty();
    ++records;
  }
  EXPECT_GT(records, 0);
  return found;
}

bool ReadPublishedSeqFile(const std::string& dbname, PublishedSeqOnDisk* out) {
  const std::string path = CrashSafePubSeqFileName(dbname);
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    return false;
  }
  const ssize_t n = ::pread(fd, out, sizeof(*out), 0);
  ::close(fd);
  return n == static_cast<ssize_t>(sizeof(*out));
}

// Mirrors DBImpl::PublishedWalRecordStart: the published offset of the
// log-index kind is a record's content start, the seek target is its record
// start, one raw header earlier (after the raw log prefix).
uint64_t PublishedRecordStart(uint64_t offset, uint32_t kind) {
  if (kind == 2) {
    return offset >= sizeof(log::RawRecHeader) ? offset - sizeof(log::RawRecHeader) : 0;
  }
  return offset;
}

bool SetPublishedSeqGeneration(const std::string& dbname, uint64_t g) {
  const std::string path = CrashSafePubSeqFileName(dbname);
  int fd = ::open(path.c_str(), O_WRONLY);
  if (fd < 0) {
    return false;
  }
  const ssize_t n =
      ::pwrite(fd, &g, sizeof(g), offsetof(PublishedSeqOnDisk, generation));
  ::close(fd);
  return n == static_cast<ssize_t>(sizeof(g));
}

bool SetPublishedSeqWalOffsetKind(const std::string& dbname, uint32_t kind) {
  const std::string path = CrashSafePubSeqFileName(dbname);
  int fd = ::open(path.c_str(), O_WRONLY);
  if (fd < 0) {
    return false;
  }
  const ssize_t n =
      ::pwrite(fd, &kind, sizeof(kind),
               offsetof(PublishedSeqOnDisk, wal_offset_kind));
  ::close(fd);
  return n == static_cast<ssize_t>(sizeof(kind));
}

bool ZeroPublishedSeqFile(const std::string& dbname) {
  const std::string path = CrashSafePubSeqFileName(dbname);
  const std::string zeros(4096, '\0');
  int fd = ::open(path.c_str(), O_WRONLY);
  if (fd < 0) {
    return false;
  }
  const ssize_t n = ::pwrite(fd, zeros.data(), zeros.size(), 0);
  ::close(fd);
  return n == static_cast<ssize_t>(zeros.size());
}

int CountL0(DB* db, const std::string& cf_name = "") {
  std::vector<LiveFileMetaData> files;
  db->GetLiveFilesMetaData(&files);
  int n = 0;
  for (const auto& f : files) {
    if (f.level == 0 && (cf_name.empty() || f.column_family_name == cf_name)) {
      n++;
    }
  }
  return n;
}

#if !defined(OS_WIN)
// Only exec/_exit run between fork and exec; DB and SyncPoint state are
// initialized in the new process, including Env's background worker threads.
int RunCrashChild(const std::string& dbname, const char* scenario,
                  const std::string& arg = "") {
  char exe[] = "/proc/self/exe";
  char flag[] = "--crash-child";
  char* argv[] = {exe, flag, const_cast<char*>(scenario),
                  const_cast<char*>(dbname.c_str()),
                  const_cast<char*>(arg.c_str()), nullptr};
  const pid_t pid = ::fork();
  if (pid == 0) {
    ::execv(exe, argv);
    ::_exit(127);
  }
  if (pid < 0) {
    return -1;
  }
  int st = 0;
  pid_t waited;
  do {
    waited = ::waitpid(pid, &st, 0);
  } while (waited < 0 && errno == EINTR);
  return waited == pid && WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

const char* crash_child_db = nullptr;
const char* crash_child_arg = nullptr;

class CrashChild : public ::testing::Test {
 protected:
  const std::string dbname_ = crash_child_db ? crash_child_db : "";
  const std::string arg_ = crash_child_arg ? crash_child_arg : "";
};

const int kKindPrepChildCrashed = 42;

TEST_F(CrashChild, DISABLED_KindPrep) {
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  SyncPoint::GetInstance()->SetCallBack(
      arg_, [](void*) { ::_exit(kKindPrepChildCrashed); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* db = nullptr;
  Status s = DB::Open(log_index, dbname_, &db);
  ::_exit(s.ok() ? 1 : 2);
}
#endif

}  // namespace

class DBCsppCrashSafeTest : public DBTestBase {
 public:
  DBCsppCrashSafeTest()
      : DBTestBase("db_cspp_crash_safe_test", /*env_do_fsync=*/false) {}
  void CheckWritePreparedCrashRecovery(const char* child_test);
};

// Position bookkeeping behind the published WAL cursor. No DB involved.
TEST(LogsWithPrepTrackerTest, PendingPositionIsTheEarliestRecordOffset) {
  LogsWithPrepTracker tracker;
  std::pair<uint64_t, uint64_t> pos{0, 12345};
  ASSERT_FALSE(tracker.FindMinPendingPos(&pos));
  // No outstanding prepare: the fast path does not even touch the output.
  ASSERT_EQ(pos.second, 12345U);
  ASSERT_FALSE(tracker.FindMinPendingPos(nullptr));

  tracker.MarkLogAsContainingPrepSection(10, 200);
  tracker.MarkLogAsContainingPrepSection(10, 100);
  tracker.MarkLogAsContainingPrepSection(20, 300);
  ASSERT_EQ(tracker.TEST_OutstandingPrep(10), 2U);
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos));
  ASSERT_EQ(pos.first, 10U);
  ASSERT_EQ(pos.second, 100U);

  // The common commit path passes an empty list, not nullptr: nothing is
  // skipped, the pending prepare still pins the cursor.
  autovector<std::pair<uint64_t, uint64_t>> none;
  pos = {0, 0};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos, &none));
  ASSERT_EQ(pos.first, 10U);
  ASSERT_EQ(pos.second, 100U);

  // One of the two prepares in log 10 is resolved. The log still pins the
  // cursor, at the earliest registered position.
  tracker.MarkLogAsHavingPrepSectionFlushed(10);
  pos = {0, 0};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos));
  ASSERT_EQ(pos.first, 10U);
  ASSERT_EQ(pos.second, 100U);

  // A write group resolving the remaining prepare of log 10 skips that log,
  // but does not erase it: it still pins WAL retention.
  autovector<std::pair<uint64_t, uint64_t>> resolves{{10, 1}};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos, &resolves));
  ASSERT_EQ(pos.first, 20U);
  ASSERT_EQ(pos.second, 300U);
  ASSERT_EQ(tracker.TEST_OutstandingPrep(10), 1U);
  ASSERT_EQ(tracker.TEST_LogsWithPrepSize(), 2U);
}

TEST(LogsWithPrepTrackerTest, OneGroupResolvingTwoLogsStopsAtTheThird) {
  LogsWithPrepTracker tracker;
  tracker.MarkLogAsContainingPrepSection(10, 100);
  tracker.MarkLogAsContainingPrepSection(20, 300);
  tracker.MarkLogAsContainingPrepSection(30, 500);
  std::pair<uint64_t, uint64_t> pos;
  // One write group commits the transactions prepared in logs 10 and 20; the
  // prepare in log 30 is still pending.
  autovector<std::pair<uint64_t, uint64_t>> resolves{{10, 1}, {20, 1}};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos, &resolves));
  ASSERT_EQ(pos.first, 30U);
  ASSERT_EQ(pos.second, 500U);
  // Skipping is a hint for this group only: the skipped logs are not erased,
  // they still pin WAL retention.
  ASSERT_EQ(tracker.TEST_LogsWithPrepSize(), 3U);
  ASSERT_EQ(tracker.TEST_OutstandingPrep(10), 1U);
  ASSERT_EQ(tracker.TEST_OutstandingPrep(20), 1U);
  // The same group also resolves log 30: nothing is left to pin.
  resolves.emplace_back(30, 1);
  ASSERT_FALSE(tracker.FindMinPendingPos(&pos, &resolves));
}

TEST(LogsWithPrepTrackerTest, ResolvingLaterLogKeepsEarlierLogPinned) {
  LogsWithPrepTracker tracker;
  tracker.MarkLogAsContainingPrepSection(10, 100);
  tracker.MarkLogAsContainingPrepSection(20, 300);
  std::pair<uint64_t, uint64_t> pos;
  // This write group commits only the transaction prepared in log 20. The
  // earlier log is still pending and must keep pinning the cursor.
  autovector<std::pair<uint64_t, uint64_t>> resolves{{20, 1}};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos, &resolves));
  ASSERT_EQ(pos.first, 10U);
  ASSERT_EQ(pos.second, 100U);
  // The mark lands after the write completed; log 10 alone remains.
  tracker.MarkLogAsHavingPrepSectionFlushed(20);
  pos = {0, 0};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos));
  ASSERT_EQ(pos.first, 10U);
  ASSERT_EQ(pos.second, 100U);
  // A later group resolves log 10 and needs no pin.
  autovector<std::pair<uint64_t, uint64_t>> resolves_10{{10, 1}};
  ASSERT_FALSE(tracker.FindMinPendingPos(&pos, &resolves_10));
}

TEST(LogsWithPrepTrackerTest, UnknownOffsetPinsAtFileStartAndCleanupIsLazy) {
  LogsWithPrepTracker tracker;
  // The default offset 0 means "position unknown" and wins over a known one.
  tracker.MarkLogAsContainingPrepSection(7);
  tracker.MarkLogAsContainingPrepSection(7, 64);
  std::pair<uint64_t, uint64_t> pos{0, 99};
  ASSERT_TRUE(tracker.FindMinPendingPos(&pos));
  ASSERT_EQ(pos.first, 7U);
  ASSERT_EQ(pos.second, 0U);

  autovector<std::pair<uint64_t, uint64_t>> resolves{{7, 2}};
  ASSERT_FALSE(tracker.FindMinPendingPos(&pos, &resolves));
  ASSERT_EQ(tracker.TEST_LogsWithPrepSize(), 1U);

  tracker.MarkLogAsHavingPrepSectionFlushed(7);
  tracker.MarkLogAsHavingPrepSectionFlushed(7);
  ASSERT_EQ(tracker.TEST_OutstandingPrep(7), 0U);
  // outstanding_ == 0 takes the fast path: no locking, no lazy cleanup.
  ASSERT_FALSE(tracker.FindMinPendingPos(&pos));
  ASSERT_EQ(tracker.TEST_LogsWithPrepSize(), 1U);
  // The WAL retention query is the cleanup point.
  ASSERT_EQ(tracker.FindMinLogContainingOutstandingPrep(), 0U);
  ASSERT_EQ(tracker.TEST_LogsWithPrepSize(), 0U);
  ASSERT_EQ(tracker.TEST_PreparedSectionCompletedSize(), 0U);
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_RegisteredMemTables) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  if (arg_ == "osl") SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "first", "1"));
  ASSERT_OK(static_cast<DBImpl*>(child_db)->TEST_SwitchMemtable());
  ASSERT_OK(child_db->Put(WriteOptions(), "second", "2"));
  ASSERT_OK(static_cast<DBImpl*>(child_db)->TEST_SwitchMemtable());
  // The registered empty active file must also exist for prefix recovery.
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, MissingRegisteredMemTableUsesFullWal) {
  Close();
  for (bool osl : {false, true}) {
    for (int missing : {0, 1, 2, 3}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(missing);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      ASSERT_EQ(RunCrashChild(dbname_, "RegisteredMemTables",
                              osl ? "osl" : "cspp"), 42);
      const auto registered = ListLeftovers(options, dbname_);
      ASSERT_EQ(registered.size(), 3U);
      if (missing == 3) {
        for (const auto& path : registered) ASSERT_OK(env_->DeleteFile(path));
      } else {
        ASSERT_OK(env_->DeleteFile(registered[missing]));
      }
      std::atomic<int> converted{0};
      SyncPoint::GetInstance()->SetCallBack(
          "MemTableRep::ConvertToSST:After",
          [&](void*) { ++converted; });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(TryReopen(options));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      // Recovery may convert an intact prefix before discovering the missing
      // registered file, but must discard that prefix and replay the full WAL.
      ASSERT_EQ(converted.load(), missing == 3 ? 0 : missing);
      ASSERT_EQ(Get("first"), "1");
      ASSERT_EQ(Get("second"), "2");
      ASSERT_EQ(NumTableFilesAtLevel(0), 0);
      ASSERT_OK(Flush());
      ASSERT_EQ(NumTableFilesAtLevel(0), 1);
      Close();
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("first"), "1");
      ASSERT_EQ(Get("second"), "2");
      ASSERT_EQ(NumTableFilesAtLevel(0), 1);
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, FailedRegistrationCannotAcceptWrites) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("before", "safe"));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    const auto caller = std::this_thread::get_id();
    std::atomic<int> failed{0};
    std::atomic<bool> registering_cache{false};
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::BeforeManifest", [&](void*) { registering_cache.store(true); });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* p) {
          if (!registering_cache.load()) return;
          EXPECT_NE(std::this_thread::get_id(), caller);
          ++failed;
          *static_cast<IOStatus*>(p) = IOStatus::IOError("register injection");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_NOK(Flush());
    ASSERT_GT(failed.load(), 0);
    auto* pending = dbfull()->GetVersionSet()->GetColumnFamilySet()
                        ->GetDefault()->PeekPrecreatedMemtable();
    ASSERT_NE(pending, nullptr);
    ASSERT_FALSE(pending->IsFileRegistered());
    ASSERT_NOK(dbfull()->TEST_SwitchMemtable());
    ASSERT_NOK(Put("unregistered", "must-not-commit"));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(Get("before"), "safe");
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("before"), "safe");
    ASSERT_EQ(Get("unregistered"), "NOT_FOUND");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, FailedInitialRegistrationClearsDbPointer) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    std::atomic<int> failed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RegisterMemTableFile:AfterLogAndApply", [&](void* p) {
          ++failed;
          *static_cast<Status*>(p) = Status::IOError("initial register injection");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    DB* opened = nullptr;
    const Status status = DB::Open(options, dbname_, &opened);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_NOK(status);
    ASSERT_GT(failed.load(), 0);
    ASSERT_EQ(opened, nullptr);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("after-failure", "safe"));
    Close();
  }
}

TEST_F(CrashChild, DISABLED_RegistrationCommitWindow) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  if (arg_[0] == '1') SetupOsl(&options, true);
  const char* point = arg_[2] == '0'
      ? (arg_[1] == '0' ? "DBImpl::RegisterMemTableFile:AfterLogAndApply"
                        : "DBImpl::RegisterMemTableFile:BeforeInstall")
      : (arg_[1] == '0' ? "FlushJob::MemTableCache:BeforePublish"
                        : "FlushJob::MemTableCache:AfterPublish");
  const auto arm = [&] {
    SyncPoint::GetInstance()->SetCallBack(point, [](void*) { ::_exit(42); });
    SyncPoint::GetInstance()->EnableProcessing();
  };
  if (arg_[2] == '0') arm();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "before-switch", "preserved"));
  if (arg_[2] == '1') arm();
  ASSERT_OK(child_db->Flush(FlushOptions()));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, RegistrationCommitCrashKeepsManifestInventory) {
  Close();
  for (bool osl : {false, true}) {
    for (bool marked : {false, true}) {
      for (bool switching : {false, true}) {
        SCOPED_TRACE(osl);
        SCOPED_TRACE(marked);
        SCOPED_TRACE(switching);
        Options options = BaseCrashSafeOptions(dbname_, true, false);
        if (osl) SetupOsl(&options, true);
        Destroy(options);
        const std::string arg = std::to_string(osl) + std::to_string(marked) +
                                std::to_string(switching);
        ASSERT_EQ(RunCrashChild(dbname_, "RegistrationCommitWindow", arg), 42);
        const auto registered = ListLeftovers(options, dbname_);
        ASSERT_EQ(registered.size(), 2U);
        for (const auto& path : registered) ASSERT_OK(env_->FileExists(path));
        ASSERT_OK(TryReopen(options));
        ASSERT_TRUE(dbfull()->GetVersionSet()->HasMemTableFileTracking());
        ASSERT_EQ(Get("before-switch"), switching ? "preserved" : "NOT_FOUND");
        ASSERT_OK(Put("after-crash", "committed"));
        Close();
        for (const auto& path : ListLeftovers(options, dbname_))
          ASSERT_OK(env_->FileExists(path));
        ASSERT_OK(TryReopen(options));
        ASSERT_EQ(Get("before-switch"), switching ? "preserved" : "NOT_FOUND");
        ASSERT_EQ(Get("after-crash"), "committed");
        Close();
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, FailedNewColumnFamilyRegistrationRemainsReopenable) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("existing", "preserved"));
    std::atomic<int> failed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RegisterMemTableFile:AfterLogAndApply", [&](void* p) {
          ++failed;
          *static_cast<Status*>(p) = Status::IOError("new CF register injection");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ColumnFamilyHandle* handle = nullptr;
    const Status created = db_->CreateColumnFamily(options, "failed", &handle);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_NOK(created);
    ASSERT_GT(failed.load(), 0);
    ASSERT_EQ(handle, nullptr);
    ASSERT_EQ(Get("existing"), "preserved");
    // Closing and reopening also exercises manifest snapshots over this CF.
    Close();
    ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "failed"},
                                        options));
    ASSERT_EQ(Get(0, "existing"), "preserved");
    ASSERT_EQ(Get(1, "existing"), "NOT_FOUND");
    std::unique_ptr<Iterator> iterator(db_->NewIterator(ReadOptions(), handles_[1]));
    iterator->SeekToFirst();
    ASSERT_FALSE(iterator->Valid());
    ASSERT_OK(iterator->status());
    iterator.reset();
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, FileMmapRejectsReadOnlyAndSecondary) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WalFilterFallsBackToWal",
                            osl ? "10" : "00"), 0);
    std::vector<std::string> before;
    ASSERT_OK(env_->GetChildren(dbname_, &before));
    std::sort(before.begin(), before.end());
    for (bool secondary : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(secondary);
      DB* rejected = nullptr;
      const Status s = secondary
          ? DB::OpenAsSecondary(options, dbname_, dbname_ + "_secondary",
                                &rejected)
          : DB::OpenForReadOnly(options, dbname_, &rejected);
      ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
      ASSERT_EQ(rejected, nullptr);
      std::vector<std::string> after;
      ASSERT_OK(env_->GetChildren(dbname_, &after));
      std::sort(after.begin(), after.end());
      ASSERT_EQ(after, before);
    }
  }
}

TEST_F(DBCsppCrashSafeTest, ReadWriteWalRecoveryFailureDoesNotAbort) {
  class CorruptSecondRecord final : public WalFilter {
   public:
    int calls = 0;
    const char* Name() const override { return "CorruptSecondRecord"; }
    WalProcessingOption LogRecordFound(unsigned long long, const std::string&,
                                       const WriteBatch&, WriteBatch*,
                                       bool*) override {
      return ++calls == 1 ? WalProcessingOption::kContinueProcessing
                          : WalProcessingOption::kCorruptedRecord;
    }
  };
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WalFilterFallsBackToWal",
                            osl ? "10" : "00"), 0);
    auto list_sst = [&] {
      std::vector<std::string> children;
      EXPECT_OK(env_->GetChildren(dbname_, &children));
      std::vector<std::string> files;
      for (const auto& child : children) {
        if (child.size() >= 4 && child.compare(child.size() - 4, 4, ".sst") == 0)
          files.push_back(child);
      }
      std::sort(files.begin(), files.end());
      return files;
    };
    const auto before = list_sst();
    ASSERT_FALSE(before.empty());
    std::map<std::string, std::string> original_files;
    for (const auto& name : before) {
      ASSERT_OK(ReadFileToString(env_, dbname_ + "/" + name, &original_files[name]));
    }
    CorruptSecondRecord filter;
    options.memtable_crash_safe_recover = false;
    options.wal_filter = &filter;
    options.wal_recovery_mode = WALRecoveryMode::kAbsoluteConsistency;
    DB* failed = nullptr;
    const Status status = DB::Open(options, dbname_, &failed);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_EQ(failed, nullptr);
    ASSERT_EQ(filter.calls, 2);
    for (const auto& file : original_files) {
      std::string after;
      ASSERT_OK(ReadFileToString(env_, dbname_ + "/" + file.first, &after));
      ASSERT_EQ(after, file.second);
    }
    options.wal_filter = nullptr;
    options.memtable_crash_safe_recover = true;
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("a"), std::string(128, 'a'));
    ASSERT_EQ(Get("b"), std::string(128, 'b'));
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, ManifestRolloverPreservesMemTableRegistry) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    options.max_manifest_file_size = 1;
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("first", "1"));
    std::string before;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &before));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("second", "2"));
    std::string after;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &after));
    ASSERT_NE(before, after);
    const auto registered = dbfull()->GetVersionSet()->GetColumnFamilySet()
                                ->GetDefault()->GetMemTableFiles();
    ASSERT_EQ(registered.size(), 2U);
    const auto disk = ListLeftovers(options, dbname_);
    ASSERT_EQ(disk.size(), 2U);
    for (uint64_t number : registered) {
      const auto path = MakeTableFileName(dbname_, number);
      ASSERT_EQ(std::count(disk.begin(), disk.end(), path), 1);
      ASSERT_OK(env_->FileExists(path));
    }
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("first"), "1");
    ASSERT_EQ(Get("second"), "2");
    Close();
  }
}

TEST_F(CrashChild, DISABLED_LegacyManifestWal) {
  Options options = BaseCrashSafeOptions(dbname_, false, false);
  options.memtable_factory = std::make_shared<SkipListFactory>();
  options.table_factory = Options().table_factory;
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  WriteOptions write;
  write.sync = true;
  ASSERT_OK(child_db->Put(write, "legacy-first", "one"));
  ASSERT_OK(child_db->Put(write, "legacy-second", "two"));
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, LegacyManifestWithoutTrackingUsesFullWal) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "LegacyManifestWal"), 42);
    ASSERT_TRUE(ListLeftovers(options, dbname_).empty());
    std::vector<std::string> children;
    ASSERT_OK(env_->GetChildren(dbname_, &children));
    uint64_t wal_number = 0;
    for (const auto& child : children) {
      uint64_t number;
      FileType type;
      if (ParseFileName(child, &number, &type) && type == kWalFile)
        wal_number = std::max(wal_number, number);
    }
    ASSERT_NE(wal_number, 0U);
    uint64_t wal_size = 0;
    ASSERT_OK(env_->GetFileSize(LogFileName(dbname_, wal_number), &wal_size));
    ASSERT_GT(wal_size, 0U);
    // Valid classic sidecar deliberately points past both keys. An inventory
    // without tracking cannot justify skipping this WAL prefix.
    PublishedSeqOnDisk record;
    record.magic = 0x5145534255505343ULL;
    record.version = 1;
    record.header_size = sizeof(record);
    record.wal_offset_kind = 1;
    record.kind_since_wal = static_cast<uint32_t>(wal_number);
    record.generation = 2;
    record.pubseq = 2;
    record.wal_number = wal_number;
    record.wal_offset = wal_size;
    std::string sidecar(4096, '\0');
    std::memcpy(&sidecar[0], &record, sizeof(record));
    ASSERT_OK(WriteStringToFile(env_, sidecar, CrashSafePubSeqFileName(dbname_)));
    std::atomic<int> converted{0};
    std::atomic<int> reads{0};
    SyncPoint::GetInstance()->SetCallBack(
        "MemTableRep::ConvertToSST:After", [&](void*) { ++converted; });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeReadWal", [&](void*) { ++reads; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(converted.load(), 0);
    ASSERT_GT(reads.load(), 0);
    ASSERT_EQ(Get("legacy-first"), "one");
    ASSERT_EQ(Get("legacy-second"), "two");
    ASSERT_TRUE(dbfull()->GetVersionSet()->HasMemTableFileTracking());
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("legacy-first"), "one");
    ASSERT_EQ(Get("legacy-second"), "two");
    Close();
  }
}

TEST_F(CrashChild, DISABLED_FlushManifestWindow) {
  ASSERT_EQ(arg_.size(), 2U);
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  if (arg_[0] == '1') SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "converted", "durable"));
  SyncPoint::GetInstance()->SetCallBack(
      arg_[1] == '0' ? "FlushJob::BeforeManifest"
                     : "FlushJob::AfterManifest",
      [](void*) { ::_exit(42); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Flush(FlushOptions()));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, ConversionCrashAcrossManifestCommit) {
  Close();
  for (bool osl : {false, true}) {
    for (bool committed : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(committed);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      const std::string arg = std::string(osl ? "1" : "0") +
                              (committed ? "1" : "0");
      ASSERT_EQ(RunCrashChild(dbname_, "FlushManifestWindow", arg), 42);
      const auto registered = ListLeftovers(options, dbname_);
      ASSERT_FALSE(registered.empty());
      for (const auto& path : registered) ASSERT_OK(env_->FileExists(path));
      std::atomic<int> converts{0};
      SyncPoint::GetInstance()->SetCallBack(
          "MemTableRep::ConvertToSST:After",
          [&](void*) { ++converts; });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(TryReopen(options));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_EQ(converts.load(), committed ? 0 : 1);
      ASSERT_EQ(Get("converted"), "durable");
      ASSERT_EQ(CountL0(db_), 1);
      std::vector<LiveFileMetaData> files;
      db_->GetLiveFilesMetaData(&files);
      ASSERT_EQ(files.size(), 1U);
      if (!committed) {
        const std::string path = MakeTableFileName(dbname_, files[0].file_number);
        ASSERT_EQ(std::count(registered.begin(), registered.end(), path), 1);
        ASSERT_OK(env_->FileExists(path));
      }
      Close();
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("converted"), "durable");
      ASSERT_EQ(CountL0(db_), 1);
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, GarbageCollectionKeepsActiveAndCachedMemTables) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    std::atomic<int> published{0};
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::MemTableCache:BeforePublish", [&](void*) {
          std::vector<std::string> expected;
          for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
            for (uint64_t number : cfd->GetMemTableFiles()) {
              expected.push_back(MakeTableFileName(dbname_, number));
            }
          }
          ASSERT_EQ(ListLeftovers(options, dbname_), expected);
          for (const auto& path : expected) ASSERT_OK(env_->FileExists(path));
        });
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::MemTableCache:AfterPublish", [&](void*) { ++published; });
    ASSERT_OK(Put("first", "1"));
    ASSERT_OK(Flush());
    ASSERT_GT(published.load(), 0);
    ASSERT_OK(Put("active", "2"));
    const auto registered = dbfull()->GetVersionSet()->GetColumnFamilySet()
                                ->GetDefault()->GetMemTableFiles();
    ASSERT_GE(registered.size(), 2U);
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(db_->EnableFileDeletions(true));
    for (uint64_t number : registered) {
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, number)));
    }
    ASSERT_EQ(Get("first"), "1");
    ASSERT_EQ(Get("active"), "2");
    Close();
    const auto kept = ListLeftovers(options, dbname_);
    ASSERT_FALSE(kept.empty());
    for (const auto& path : kept) ASSERT_OK(env_->FileExists(path));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("first"), "1");
    ASSERT_EQ(Get("active"), "2");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, EmptyFlushRetiresSourceFileWithoutFullScan) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    options.delete_obsolete_files_period_micros = UINT64_MAX;
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const std::string source =
        MakeTableFileName(dbname_, cfd->mem()->GetFileNumber());
    ASSERT_OK(env_->FileExists(source));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_TRUE(files.empty());
    ASSERT_TRUE(env_->FileExists(source).IsNotFound());
    const auto active = ListLeftovers(options, dbname_);
    ASSERT_EQ(active.size(), 2U);
    for (const auto& path : active) ASSERT_OK(env_->FileExists(path));
    const auto converted = MakeTableFileName(dbname_, cfd->mem()->GetFileNumber());
    ASSERT_OK(Put("converted", "preserved"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), 1U);
    ASSERT_EQ(MakeTableFileName(dbname_, files[0].file_number), converted);
    ASSERT_OK(env_->FileExists(converted));
    for (const auto& path : ListLeftovers(options, dbname_))
      ASSERT_OK(env_->FileExists(path));
    ASSERT_EQ(Get("converted"), "preserved");
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("converted"), "preserved");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, DroppedCfRetiresSourceFilesWithoutFullScan) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    options.delete_obsolete_files_period_micros = UINT64_MAX;
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    CreateAndReopenWithCF({"retire"}, options);
    ASSERT_OK(Put(0, "keep", "one"));
    ASSERT_OK(Put(1, "drop", "two"));
    const auto registered = dbfull()->GetVersionSet()->GetColumnFamilySet()
                                ->GetColumnFamily(1)->GetMemTableFiles();
    ASSERT_EQ(registered.size(), 2U);
    for (uint64_t number : registered)
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, number)));
    ASSERT_OK(db_->DropColumnFamily(handles_[1]));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
    handles_.pop_back();
    // An ordinary flush provides normal obsolete-file GC, without a scan.
    ASSERT_OK(Flush(0));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    for (uint64_t number : registered)
      ASSERT_TRUE(env_->FileExists(MakeTableFileName(dbname_, number)).IsNotFound());
    ASSERT_EQ(dbfull()->GetVersionSet()->GetColumnFamilySet()
                  ->GetColumnFamily(1), nullptr);
    for (const auto& path : ListLeftovers(options, dbname_))
      ASSERT_OK(env_->FileExists(path));
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), 1U);
    ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, files[0].file_number)));
    ASSERT_EQ(Get(0, "keep"), "one");
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("keep"), "one");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, CheckpointDoesNotHardLinkWritableMemTable) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("checkpoint", "original"));
    const auto registered = dbfull()->GetVersionSet()->GetColumnFamilySet()
                                ->GetDefault()->GetMemTableFiles();
    ASSERT_EQ(registered.size(), 2U);
    const uint64_t number = dbfull()->GetVersionSet()->GetColumnFamilySet()
                                ->GetDefault()->mem()->GetFileNumber();
    ASSERT_EQ(registered.count(number), 1U);
    const std::string checkpoint_dir = dbname_ + ".checkpoint";
    Options copy_options = options;
    copy_options.wal_dir = checkpoint_dir;
    ASSERT_OK(DestroyDB(checkpoint_dir, copy_options));
    Checkpoint* raw = nullptr;
    ASSERT_OK(Checkpoint::Create(db_, &raw));
    std::unique_ptr<Checkpoint> checkpoint(raw);
    ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir, UINT64_MAX));
    // This memtable is still mutable, and hence must not be a live SST.
    const auto& after = dbfull()->GetVersionSet()->GetColumnFamilySet()
                            ->GetDefault()->GetMemTableFiles();
    if (after.count(number)) {
      ASSERT_TRUE(env_->FileExists(MakeTableFileName(checkpoint_dir, number))
                      .IsNotFound());
    }
    ASSERT_OK(Put("checkpoint", "source-changed"));
    DB* copy_raw = nullptr;
    ASSERT_OK(DB::Open(copy_options, checkpoint_dir, &copy_raw));
    std::unique_ptr<DB> copy(copy_raw);
    std::string value;
    ASSERT_OK(copy->Get(ReadOptions(), "checkpoint", &value));
    ASSERT_EQ(value, "original");
    copy.reset();
    checkpoint.reset();
    ASSERT_OK(DestroyDB(checkpoint_dir, copy_options));
    Close();
  }
}



TEST_F(DBCsppCrashSafeTest, OpenAndCreateColumnFamilyRegisterNextMemTable) {
  Close();
  for (bool osl : {false, true}) {
    for (bool atomic : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(atomic);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      options.atomic_flush = atomic;
      options.avoid_flush_during_shutdown = true;
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(TryReopen(options));
      auto* default_cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()
                              ->GetColumnFamily(0);
      dbfull()->TEST_LockMutex();
      auto* default_head = default_cfd->PeekPrecreatedMemtable();
      const uint64_t default_cache = default_head ? default_head->GetFileNumber() : 0;
      dbfull()->TEST_UnlockMutex();
      ASSERT_NE(default_cache, 0U);
      ASSERT_EQ(default_cfd->GetMemTableFiles()
                    .count(default_cache), 1U);

      ColumnFamilyHandle* handle = nullptr;
      ASSERT_OK(db_->CreateColumnFamily(options, "bootstrap", &handle));
      auto* created_cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()
                              ->GetColumnFamily(handle->GetID());
      dbfull()->TEST_LockMutex();
      auto* created_head = created_cfd->PeekPrecreatedMemtable();
      const uint64_t created_cache = created_head ? created_head->GetFileNumber() : 0;
      dbfull()->TEST_UnlockMutex();
      ASSERT_NE(created_cache, 0U);
      ASSERT_EQ(created_cfd->GetMemTableFiles()
                    .count(created_cache), 1U);
      std::atomic<int> front_registrations{0};
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::RegisterMemTableFile:BeforeLogAndApply",
          [&](void*) { ++front_registrations; });
      ASSERT_OK(Put("default", "1"));
      ASSERT_OK(Flush());
      ASSERT_EQ(default_cfd->mem()->GetFileNumber(), default_cache);
      ASSERT_TRUE(default_cfd->mem()->IsFileRegistered());
      ASSERT_OK(db_->Put(WriteOptions(), handle, "created", "2"));
      ASSERT_OK(db_->Flush(FlushOptions(), handle));
      ASSERT_EQ(created_cfd->mem()->GetFileNumber(), created_cache);
      ASSERT_TRUE(created_cfd->mem()->IsFileRegistered());
      ASSERT_EQ(front_registrations.load(), 0);
      ASSERT_OK(db_->DestroyColumnFamilyHandle(handle));
      Close();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, SwitchWaitsForPendingCacheRegistration) {
  Close();
  for (bool osl : {false, true}) {
    for (bool atomic : {false, true}) {
      for (int mode : {0, 1, 2, 3}) {  // Success, failure, shutdown, already committed.
        const bool fail = mode == 1;
        const bool shutdown = mode == 2;
        SCOPED_TRACE(osl);
        SCOPED_TRACE(atomic);
        SCOPED_TRACE(mode);
        Options options = BaseCrashSafeOptions(dbname_, true, false);
        options.atomic_flush = atomic;
        options.max_bgerror_resume_count = 0;
        options.avoid_flush_during_shutdown = true;
        if (osl) SetupOsl(&options, true);
        Destroy(options);
        SyncPoint::GetInstance()->EnableProcessing();
        ASSERT_OK(TryReopen(options));
        auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()
                        ->GetColumnFamily(0);
        ASSERT_OK(Put("first", "1"));

        std::mutex mu;
        std::condition_variable cv;
        bool paused = false, release = false, waiting = false;
        bool flush_done = false, switch_done = false, pause_timeout = false;
        std::atomic<int> frontend_registrations{0};
        const auto caller = std::this_thread::get_id();
        std::atomic<bool> arm{false}, inject{false};
        SyncPoint::GetInstance()->SetCallBack(
            "FlushJob::BeforeManifest", [&](void*) { arm.store(true); });
        SyncPoint::GetInstance()->SetCallBack(
            "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
              if (!arm.exchange(false)) return;
              std::unique_lock<std::mutex> lk(mu);
              paused = true;
              inject.store(fail);
              cv.notify_all();
              // Do not strand the flush thread if an assertion misses the hook.
              pause_timeout = !cv.wait_for(lk, std::chrono::seconds(30),
                                          [&] { return release; });
            });
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::SwitchMemtable:BeforeInstallMemTable", [&](void*) {
              if (mode != 3) return;
              std::unique_lock<std::mutex> lk(mu);
              if (!paused) return;
              waiting = true;
              cv.notify_all();
              if (!cv.wait_for(lk, std::chrono::seconds(30),
                               [&] { return release && flush_done; }))
                std::abort();
            });
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::SwitchMemtable:MemTableCacheMiss", [&](void* p) {
              EXPECT_NE(static_cast<MemTable*>(p)->GetFileNumber(), 0U);
              if (mode == 3) return;
              std::lock_guard<std::mutex> lk(mu);
              waiting = true;
              cv.notify_all();
            });
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::RegisterMemTableFile:BeforeLogAndApply", [&](void*) {
              EXPECT_NE(std::this_thread::get_id(), caller);
              ++frontend_registrations;
            });
        SyncPoint::GetInstance()->SetCallBack(
            "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* p) {
              if (inject.exchange(false)) {
                *static_cast<IOStatus*>(p) = IOStatus::IOError("cache wait injection");
              }
            });
        Status flush_status, switch_status;
        std::thread flush_thread([&] {
          flush_status = Flush();
          std::lock_guard<std::mutex> lk(mu);
          flush_done = true;
          cv.notify_all();
        });
        bool reached_pause;
        {
          std::unique_lock<std::mutex> lk(mu);
          reached_pause = cv.wait_for(lk, std::chrono::seconds(10),
                                      [&] { return paused || flush_done; }) && paused;
        }
        std::vector<uint64_t> cache_files;
        std::vector<std::string> before_switch, after_switch;
        uint64_t active_file = 0;
        if (reached_pause) {
          dbfull()->TEST_LockMutex();
          if (auto* head = cfd->PeekPrecreatedMemtable()) {
            cache_files.push_back(head->GetFileNumber());
          }
          active_file = cfd->mem()->GetFileNumber();
          dbfull()->TEST_UnlockMutex();
          EXPECT_OK(env_->GetChildren(dbname_, &before_switch));
          EXPECT_OK(Put("active", "2"));
        }
        std::thread switch_thread([&] {
          switch_status = dbfull()->TEST_SwitchMemtable();
          std::lock_guard<std::mutex> lk(mu);
          switch_done = true;
          cv.notify_all();
        });
        bool reached_wait;
        {
          std::unique_lock<std::mutex> lk(mu);
          reached_wait = cv.wait_for(lk, std::chrono::seconds(10),
                                     [&] { return waiting || switch_done; }) && waiting;
        }
        if (reached_pause && reached_wait) {
          // The popped head remains protected by the switch's pending output.
          std::vector<uint64_t> still_cached;
          dbfull()->TEST_LockMutex();
          if (auto* head = cfd->PeekPrecreatedMemtable()) {
            still_cached.push_back(head->GetFileNumber());
          }
          dbfull()->TEST_UnlockMutex();
          EXPECT_TRUE(still_cached.empty());
          EXPECT_OK(db_->DisableFileDeletions());
          EXPECT_OK(db_->EnableFileDeletions(true));
          for (uint64_t number : cache_files) {
            EXPECT_OK(env_->FileExists(MakeTableFileName(dbname_, number)));
          }
          EXPECT_OK(env_->GetChildren(dbname_, &after_switch));
          auto only_ssts = [](const std::vector<std::string>& children) {
            std::set<std::string> files;
            for (const auto& child : children) {
              if (child.size() >= 4 && child.compare(child.size() - 4, 4, ".sst") == 0)
                files.insert(child);
            }
            return files;
          };
          EXPECT_EQ(only_ssts(before_switch), only_ssts(after_switch));
          std::lock_guard<std::mutex> lk(mu);
          EXPECT_FALSE(switch_done);
        }
        if (shutdown && reached_wait) {
          CancelAllBackgroundWork(db_, false);
        }
        {
          std::unique_lock<std::mutex> lk(mu);
          release = true;
          cv.notify_all();
          if (!cv.wait_for(lk, std::chrono::seconds(30),
                           [&] { return flush_done && switch_done; })) {
            // A missed wakeup must fail this test instead of hanging in join.
            std::abort();
          }
        }
        flush_thread.join();
        switch_thread.join();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_TRUE(reached_pause);
        ASSERT_TRUE(reached_wait);
        ASSERT_FALSE(pause_timeout);
        ASSERT_EQ(cache_files.size(), 1U);
        ASSERT_EQ(frontend_registrations.load(), mode == 3 ? 0 : 1);
        if (shutdown) {
          ASSERT_TRUE(switch_status.IsShutdownInProgress());
          ASSERT_TRUE(flush_status.ok() || flush_status.IsShutdownInProgress());
          ASSERT_EQ(cfd->mem()->GetFileNumber(), active_file);
        } else if (fail) {
          ASSERT_TRUE(flush_status.IsIOError());
          ASSERT_TRUE(switch_status.IsIOError());
          ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());
          ASSERT_EQ(cfd->mem()->GetFileNumber(), active_file);
          ASSERT_OK(db_->DisableFileDeletions());
          ASSERT_OK(db_->EnableFileDeletions(true));
          ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, active_file)));
        } else {
          ASSERT_OK(flush_status);
          ASSERT_OK(switch_status);
          ASSERT_EQ(cfd->mem()->GetFileNumber(), cache_files.front());
          ASSERT_TRUE(cfd->mem()->IsFileRegistered());
          ASSERT_OK(Put("switched", "3"));
        }
        Close();
        ASSERT_OK(TryReopen(options));
        ASSERT_EQ(Get("first"), "1");
        ASSERT_EQ(Get("active"), "2");
        if (!fail && !shutdown) {
          ASSERT_EQ(Get("switched"), "3");
        }
        Close();
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, CacheMissRegistersWhileFlushIsPaused) {
  Close();
  for (bool osl : {false, true}) {
    for (bool atomic : {false, true}) {
      for (bool fail : {false, true}) {
        SCOPED_TRACE(osl);
        SCOPED_TRACE(atomic);
        SCOPED_TRACE(fail);
        Options options = BaseCrashSafeOptions(dbname_, true, false);
        options.atomic_flush = atomic;
        options.paranoid_checks = !fail;
        options.avoid_flush_during_shutdown = true;
        if (osl) SetupOsl(&options, true);
        Destroy(options);
        SyncPoint::GetInstance()->EnableProcessing();
        ASSERT_OK(TryReopen(options));
        auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()
                        ->GetColumnFamily(0);
        ASSERT_OK(Put("first", "1"));
        if (atomic) {
          CreateColumnFamilies({"aux"}, options);
          ASSERT_EQ(handles_.size(), 1U);
        }
        auto* aux = atomic ? handles_.back() : nullptr;
        if (atomic) {
          ASSERT_OK(db_->Put(WriteOptions(), aux, "aux-first", "3"));
        }
        std::mutex mu;
        std::condition_variable cv;
        bool paused = false, release = false, done = false, waiting = false;
        bool pause_timeout = false;
        std::atomic<bool> first_convert{true};
        std::atomic<int> conversions{0};
        const auto caller = std::this_thread::get_id();
        std::thread::id switch_id;
        std::atomic<int> registrations{0};
        std::atomic<int> foreground_registrations{0};
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::SwitchMemtable:MemTableCacheMiss", [&](void*) {
              std::lock_guard<std::mutex> lk(mu);
              waiting = true;
              cv.notify_all();
            });
        SyncPoint::GetInstance()->SetCallBack(
            "MemTableRep::ConvertToSST:Before", [&](void*) {
              if (!first_convert.exchange(false)) return;
              std::unique_lock<std::mutex> lk(mu);
              paused = true;
              cv.notify_all();
              pause_timeout = !cv.wait_for(lk, std::chrono::seconds(30),
                                          [&] { return release; });
            });
        SyncPoint::GetInstance()->SetCallBack(
            "FlushJob::ConvertToSST:Status", [&](void* p) {
              EXPECT_TRUE(static_cast<Status*>(p)->ok());
              // Atomic flush runs aux first, then default; fail only the last.
              if (++conversions == (atomic ? 2 : 1) && fail)
                *static_cast<Status*>(p) = Status::IOError("ignored table flush injection");
            });
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::RegisterMemTableFile:BeforeLogAndApply", [&](void*) {
              std::lock_guard<std::mutex> lk(mu);
              EXPECT_NE(std::this_thread::get_id(), caller);
              if (std::this_thread::get_id() == switch_id)
                ++foreground_registrations;
              else
                ++registrations;
            });
        FlushOptions flush_options;
        flush_options.wait = false;
        const Status flush_status = atomic
            ? db_->Flush(flush_options, {db_->DefaultColumnFamily(), aux})
            : db_->Flush(flush_options);
        bool reached_pause;
        {
          std::unique_lock<std::mutex> lk(mu);
          reached_pause = cv.wait_for(lk, std::chrono::seconds(10),
                                      [&] { return paused; });
        }
        dbfull()->TEST_LockMutex();
        const bool cache_empty = cfd->PeekPrecreatedMemtable() == nullptr;
        dbfull()->TEST_UnlockMutex();
        EXPECT_TRUE(cache_empty);
        EXPECT_OK(Put("second", "2"));
        Status switch_status;
        std::thread switch_thread([&] {
          {
            std::lock_guard<std::mutex> lk(mu);
            switch_id = std::this_thread::get_id();
          }
          switch_status = dbfull()->TEST_SwitchMemtable();
          std::lock_guard<std::mutex> lk(mu);
          done = true;
          cv.notify_all();
        });
        bool reached_wait;
        bool completed_before_release;
        {
          std::unique_lock<std::mutex> lk(mu);
          reached_wait = cv.wait_for(
              lk, std::chrono::seconds(10), [&] { return waiting || done; }) &&
                         waiting;
        }
        {
          std::unique_lock<std::mutex> lk(mu);
          completed_before_release = cv.wait_for(
              lk, std::chrono::seconds(10), [&] { return done; });
          release = true;
          cv.notify_all();
          if (!cv.wait_for(lk, std::chrono::seconds(30), [&] { return done; }))
            std::abort();
        }
        switch_thread.join();
        ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_TRUE(reached_pause);
        ASSERT_TRUE(reached_wait);
        ASSERT_TRUE(completed_before_release);
        ASSERT_FALSE(pause_timeout);
        ASSERT_OK(flush_status);
        ASSERT_OK(switch_status);
        ASSERT_OK(dbfull()->TEST_GetBGError());
        ASSERT_TRUE(cfd->mem()->IsFileRegistered());
        ASSERT_EQ(foreground_registrations.load(), 1);
        ASSERT_EQ(conversions.load(), atomic ? 2 : 1);
        ASSERT_EQ(registrations.load(), 0);
        if (atomic) {
          auto* aux_cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()
                              ->GetColumnFamily(aux->GetID());
          dbfull()->TEST_LockMutex();
          auto* aux_head = aux_cfd->PeekPrecreatedMemtable();
          const uint64_t aux_cache_number = aux_head ? aux_head->GetFileNumber() : 0;
          dbfull()->TEST_UnlockMutex();
          ASSERT_NE(aux_cache_number, 0U);
          ASSERT_EQ(dbfull()->GetVersionSet()->GetColumnFamilySet()
                        ->GetColumnFamily(aux->GetID())->GetMemTableFiles()
                        .count(aux_cache_number), fail ? 0U : 1U);
          if (fail) {
            ASSERT_OK(dbfull()->TEST_SwitchMemtable(aux_cfd));
            ASSERT_EQ(aux_cfd->mem()->GetFileNumber(), aux_cache_number);
            ASSERT_TRUE(aux_cfd->mem()->IsFileRegistered());
            ASSERT_EQ(aux_cfd->GetMemTableFiles().count(aux_cache_number), 1U);
          }
        }
        Close();
        if (atomic) {
          ASSERT_OK(TryReopenWithColumnFamilies({"default", "aux"}, options));
          ASSERT_EQ(Get(0, "first"), "1");
          ASSERT_EQ(Get(0, "second"), "2");
          ASSERT_EQ(Get(1, "aux-first"), "3");
        } else {
          ASSERT_OK(TryReopen(options));
          ASSERT_EQ(Get("first"), "1");
          ASSERT_EQ(Get("second"), "2");
        }
        Close();
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, FrontendCacheMissRegistrationFailure) {
  Close();
  for (bool osl : {false, true}) {
    for (bool after_sync : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(after_sync);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      options.max_bgerror_resume_count = 0;
      options.avoid_flush_during_shutdown = true;
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      ASSERT_OK(Put("first", "1"));
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
      ASSERT_OK(Put("active", "2"));
      auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
      const uint64_t active = cfd->mem()->GetFileNumber();
      ASSERT_EQ(cfd->PeekPrecreatedMemtable(), nullptr);
      const auto caller = std::this_thread::get_id();
      int injected = 0;
      uint64_t candidate = 0;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::SwitchMemtable:MemTableCacheMiss", [&](void* p) {
            candidate = static_cast<MemTable*>(p)->GetFileNumber();
            EXPECT_NE(candidate, active);
            EXPECT_EQ(cfd->PeekPrecreatedMemtable(), nullptr);
          });
      SyncPoint::GetInstance()->SetCallBack(
          after_sync ? "VersionSet::ProcessManifestWrites:AfterSyncManifest"
                     : "DBImpl::RegisterMemTableFile:AfterLogAndApply",
          [&](void* p) {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            ++injected;
            if (after_sync) {
              *static_cast<IOStatus*>(p) = IOStatus::IOError("frontend register injection");
            } else {
              *static_cast<Status*>(p) = Status::IOError("frontend register injection");
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_TRUE(dbfull()->TEST_SwitchMemtable().IsIOError());
      ASSERT_EQ(injected, 1);
      ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());
      ASSERT_EQ(cfd->mem()->GetFileNumber(), active);
      ASSERT_NE(candidate, 0U);
      ASSERT_EQ(cfd->GetMemTableFiles().count(candidate), after_sync ? 0U : 1U);
      ASSERT_EQ(cfd->PeekPrecreatedMemtable(), nullptr);
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, candidate)));
      ASSERT_NOK(Put("rejected", "3"));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_OK(db_->DisableFileDeletions());
      ASSERT_OK(db_->EnableFileDeletions(true));
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, active)));
      ASSERT_EQ(Get("first"), "1");
      ASSERT_EQ(Get("active"), "2");
      Close();
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("first"), "1");
      ASSERT_EQ(Get("active"), "2");
      ASSERT_EQ(Get("rejected"), "NOT_FOUND");
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, FailedCacheRegistrationSurvivesGcAndReopen) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    options.max_bgerror_resume_count = 0;
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("retry", "preserved"));
    std::vector<std::string> pending;
    std::atomic<bool> pending_commit{false};
    SyncPoint::GetInstance()->SetCallBack("FlushJob::BeforeManifest", [&](void*) {
      std::vector<std::string> children;
      ASSERT_OK(env_->GetChildren(dbname_, &children));
      for (const auto& child : children) {
        if (child.size() >= 4 && child.compare(child.size() - 4, 4, ".sst") == 0)
          pending.push_back(dbname_ + "/" + child);
      }
      pending_commit.store(true);
    });
    std::atomic<bool> injected{false};
    std::atomic<int> published{0};
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* p) {
          if (pending_commit.load() && !injected.exchange(true))
            *static_cast<IOStatus*>(p) = IOStatus::IOError("cache register injection");
        });
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::MemTableCache:AfterPublish", [&](void*) { ++published; });
    ASSERT_NOK(Flush());
    ASSERT_TRUE(injected.load());
    ASSERT_EQ(published.load(), 0);
    ASSERT_GE(pending.size(), 3U);  // converting input, active, pending cache
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(db_->EnableFileDeletions(true));
    for (const auto& path : pending) ASSERT_OK(env_->FileExists(path));
    SyncPoint::GetInstance()->ClearCallBack("FlushJob::BeforeManifest");
    // Plain MANIFEST IOError is fatal under the existing error policy.
    // Resume preserves that error; reopening is the supported recovery path.
    const Status resumed = db_->Resume();
    ASSERT_TRUE(resumed.IsIOError());
    ASSERT_EQ(Get("retry"), "preserved");
    Close();
    SyncPoint::GetInstance()->ClearCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("retry"), "preserved");
    published.store(0);
    ASSERT_OK(Put("after-reopen", "committed"));
    ASSERT_OK(Flush());
    ASSERT_GT(published.load(), 0);
    ASSERT_EQ(Get("retry"), "preserved");
    Close();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("retry"), "preserved");
    ASSERT_EQ(Get("after-reopen"), "committed");
    Close();
  }
}
#endif

TEST_F(DBCsppCrashSafeTest, CrashSafeRequiresFileMmapFactories) {
  Close();
  for (bool osl : {false, true}) {
    for (const char* mode : {"kDontConvert", "kDumpMem", "SkipList"}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(mode);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      if (osl) SetupOsl(&options, true);
      Options unsupported = options;
      unsupported.memtable_factory = std::string(mode) == "SkipList"
          ? std::shared_ptr<MemTableRepFactory>(new SkipListFactory)
          : EasyNewMemTableRep(osl ? "OffsetSkipList" : "CSPPMemTab",
                json({{"mem_cap", 16777216}, {"convert_to_sst", mode}}).dump());
      Destroy(options);
      DB* rejected = nullptr;
      ASSERT_TRUE(DB::Open(unsupported, dbname_, &rejected).IsInvalidArgument());
      ASSERT_EQ(rejected, nullptr);
      ASSERT_OK(TryReopen(options));
      ColumnFamilyHandle* handle = nullptr;
      ASSERT_TRUE(db_->CreateColumnFamily(unsupported, "mixed", &handle)
                      .IsInvalidArgument());
      ASSERT_EQ(handle, nullptr);
      Close();
      options.memtable_crash_safe_recover = false;
      options.avoid_flush_during_shutdown = true;
      unsupported.memtable_crash_safe_recover = false;
      ASSERT_OK(TryReopen(options));
      ASSERT_OK(db_->CreateColumnFamily(unsupported, "mixed", &handle));
      handles_.push_back(handle);
      ASSERT_OK(Put("file", "value"));
      ASSERT_OK(db_->Put(WriteOptions(), handle, "mixed", "value"));
      if (unsupported.memtable_factory->SupportConvertToSST()) {
        ASSERT_OK(db_->Flush(FlushOptions(), handle));
      }
      for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
        ASSERT_TRUE(cfd->GetMemTableFiles().empty());
      }
      Close();
      ASSERT_OK(TryReopenWithColumnFamilies(
          {"default", "mixed"}, std::vector<Options>{options, unsupported}));
      ASSERT_EQ(Get(0, "file"), "value");
      ASSERT_EQ(Get(1, "mixed"), "value");
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, RecoverOffKeepsUnregisteredMemTableFiles) {
  Close();
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl);
    Options options = BaseCrashSafeOptions(dbname_, false, false);
    options.experimental_mempurge_threshold = 2.0;
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    int registrations = 0, waits = 0, inspected = 0;
    std::atomic<int> converts{0}, purges{0};
    SyncPoint::GetInstance()->SetCallBack(
        "MemTableRep::ConvertToSST:After", [&](void*) { ++converts; });
    for (const char* point : {"DBImpl::FlushJob:MemPurgeSuccessful",
                              "DBImpl::FlushJob:MemPurgeUnsuccessful"}) {
      SyncPoint::GetInstance()->SetCallBack(point, [&](void*) { ++purges; });
    }
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RegisterMemTableFile:BeforeLogAndApply",
        [&](void*) { ++registrations; });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SwitchMemtable:MemTableCacheMiss",
        [&](void*) { ++waits; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    // Open reuses this hook for ordinary recovery MANIFEST writes.
    registrations = 0;
    ASSERT_OK(Put("sst", "1"));
    ASSERT_OK(Flush());
    ASSERT_GT(converts.load(), 0);
    ASSERT_EQ(purges.load(), 0);
    auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    ASSERT_NE(cfd->PeekPrecreatedMemtable(), nullptr);
    const uint64_t cached = cfd->PeekPrecreatedMemtable()->GetFileNumber();
    ASSERT_OK(Put("imm", "2"));
    const uint64_t immutable = cfd->mem()->GetFileNumber();
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SwitchMemtable:BeforeInstallMemTable", [&](void*) {
          ASSERT_OK(db_->DisableFileDeletions());
          ASSERT_OK(db_->EnableFileDeletions(true));
          ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, cached)));
          ++inspected;
        });
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::SwitchMemtable:BeforeInstallMemTable");
    ASSERT_EQ(inspected, 1);
    ASSERT_EQ(cfd->mem()->GetFileNumber(), cached);
    ASSERT_OK(Put("active", "3"));
    // Refill through the ordinary cache producer to check all three live roles.
    cfd->PrepareNewMemtableInBackground(*cfd->GetLatestMutableCFOptions());
    auto* precreated = cfd->PeekPrecreatedMemtable();
    ASSERT_NE(precreated, nullptr);
    const uint64_t next = precreated->GetFileNumber();
    for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
      ASSERT_TRUE(cfd->GetMemTableFiles().empty());
    }
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(db_->EnableFileDeletions(true));
    for (uint64_t number : {immutable, cached, next}) {
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, number)));
    }
    ASSERT_EQ(registrations, 0);
    ASSERT_EQ(waits, 0);
    ASSERT_EQ(Get("imm"), "2");
    ASSERT_EQ(Get("active"), "3");
    Close();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("sst"), "1");
    ASSERT_EQ(Get("imm"), "2");
    ASSERT_EQ(Get("active"), "3");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, ImmutableFactoryConvertMode) {
  Close();
  const SidePluginRepo repo;
  const json query = {{"html", false}};
  auto check = [&](const auto& factory, const auto* manip, const char* mode) {
    auto state = [&] {
      return json::parse(manip->ToString(*factory, query, repo));
    };
    auto update = [&](const json& body) {
      try {
        manip->HandleUpdate(factory.get(), query, body, repo);
        return Status::OK();
      } catch (const Status& s) {
        return s;
      }
    };
    ASSERT_EQ(state()["convert_to_sst"], mode);
    ASSERT_OK(update({{"token_use_idle", false}}));
    ASSERT_EQ(state()["token_use_idle"], false);
    ASSERT_OK(update({{"convert_to_sst", mode}}));
    const json before = state();
    for (const char* other : {"kDontConvert", "kDumpMem", "kFileMmap", "invalid"}) {
      if (std::string(other) == mode) continue;
      SCOPED_TRACE(other);
      Status s = update({{"convert_to_sst", other},
                         {"token_use_idle", true}, {"populate_read", false}});
      ASSERT_TRUE(s.IsInvalidArgument());
      ASSERT_EQ(state(), before);
    }
  };
  for (const char* mode : {"kDontConvert", "kDumpMem", "kFileMmap"}) {
    SCOPED_TRACE(mode);
    const json params = {{"mem_cap", 16777216}, {"convert_to_sst", mode}};
    for (const char* cls : {"CSPPMemTab", "OffsetSkipList"}) {
      SCOPED_TRACE(cls);
      auto factory = PluginFactorySP<MemTableRepFactory>::AcquirePlugin(
          cls, params, repo);
      ASSERT_EQ(factory->SupportCrashSafe(), std::string(mode) == "kFileMmap");
      auto* manip = PluginManip<MemTableRepFactory>::AcquirePlugin(cls, {}, repo);
      check(factory, manip, mode);
      InternalKeyComparator icmp(BytewiseComparator());
      MemTable::KeyComparator cmp(icmp);
      Arena arena;
      MutableCFOptions moptions(Options{});
      const std::string path = MakeTableFileName(dbname_, 900000);
      if (std::string(mode) == "kFileMmap") {
        ASSERT_DEATH(factory->CreateMemTableRep(
            "", moptions, cmp, &arena, nullptr, nullptr, 0), "memtable_file_path");
      }
      std::unique_ptr<MemTableRep> rep(factory->CreateMemTableRep(
          path, moptions, cmp, &arena, nullptr, nullptr, 0));
      ASSERT_EQ(enum_stdstr(rep->GetConvertKind()), mode);
      ASSERT_EQ(rep->SupportConvertToSST(), std::string(mode) != "kDontConvert");
      ASSERT_EQ(rep->SupportCrashSafe(), std::string(mode) == "kFileMmap");
      rep.reset();
      if (std::string(mode) == "kFileMmap") {
        ASSERT_OK(env_->DeleteFile(path));
      }
    }
    for (const char* cls : {"CSPPMemTabTable", "OffsetSkipListTable"}) {
      SCOPED_TRACE(cls);
      auto factory = PluginFactorySP<TableFactory>::AcquirePlugin(cls, params, repo);
      auto* manip = PluginManip<TableFactory>::AcquirePlugin(cls, {}, repo);
      check(factory, manip, mode);
    }
  }
}

TEST_F(DBCsppCrashSafeTest, RecoveredTableUsesFileSequenceBound) {
  Close();
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl ? "OSL" : "CSPP");
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) {
      SetupOsl(&options, true);
    }
    Destroy(options);
    ASSERT_OK(env_->CreateDirIfMissing(dbname_));
    options.cf_paths = {{dbname_, 0}};
    InternalKeyComparator icmp(options.comparator);
    ImmutableOptions ioptions(options);
    MutableCFOptions moptions(options);
    WriteBufferManager wb(options.db_write_buffer_size);
    std::unique_ptr<MemTable> mem(new MemTable(
        icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1));
    ASSERT_OK(mem->Add(1, kTypeValue, "key", "old", nullptr));
    ASSERT_OK(mem->Add(3, kTypeValue, "key", "new", nullptr));
    ASSERT_OK(mem->Add(4, kTypeValue, "ghost", "unpublished", nullptr));
    mem->MarkImmutable();
    const std::string leftover = MakeTableFileName(dbname_, 2);
    CopyFile(MakeTableFileName(dbname_, 1), leftover);
    mem.reset();

    IntTblPropCollectorFactories collectors;
    TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                            options.compression, options.compression_opts, 0,
                            kDefaultColumnFamilyName, 0);
    FileMetaData meta;
    meta.fd = FileDescriptor(2, 0, 0);
    meta.fd.smallest_seqno = 0;
    // The published bound need not be the sequence of any physical entry.
    meta.fd.largest_seqno = 2;
    ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
        leftover, &meta, tbo));
    ASSERT_GT(meta.fd.GetFileSize(), 0U);
    ASSERT_EQ(meta.fd.smallest_seqno, 0U);
    ASSERT_EQ(meta.fd.largest_seqno, 2U);

    const std::string fname = TableFileName(options.cf_paths, 2, 0);
    for (SequenceNumber limit : {meta.fd.largest_seqno, SequenceNumber(4),
                                 SequenceNumber(0), kMaxSequenceNumber}) {
      SCOPED_TRACE(limit);
      std::unique_ptr<FSRandomAccessFile> file;
      ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
          fname, FileOptions(), &file, nullptr));
      std::unique_ptr<RandomAccessFileReader> reader(
          new RandomAccessFileReader(std::move(file), fname));
      EnvOptions env_options;
      TableReaderOptions tro(ioptions, options.prefix_extractor, env_options,
                             icmp, 0);
      // The file header owns visibility, independently of the caller's bound.
      FileDescriptor fd = meta.fd;
      fd.largest_seqno = limit;
      tro.largest_seqno = fd.largest_seqno;
      if (osl) {
        const auto block = ReadMetaBlockE(
            reader.get(), fd.GetFileSize(), 0x62546d654d4c534fULL, ioptions,
            "OffsetSkipList");
        ASSERT_EQ(block.data.size(), 48U);
        // Packed metadata has a 40-byte prefix followed by uint64_t pubseq.
        uint64_t pubseq;
        memcpy(&pubseq, block.data.data() + 40, sizeof(pubseq));
        ASSERT_EQ(pubseq, 2U);
      }
      std::unique_ptr<TableReader> table;
      ASSERT_OK(options.table_factory->NewTableReader(
          ReadOptions(), tro, std::move(reader), fd.GetFileSize(), &table,
          true));
      const auto& compression = table->GetTableProperties()->compression_options;
      ASSERT_EQ(compression.substr(0, compression.find(';', 1)), ";pubseq:2");
      const auto* view = dynamic_cast<const TopTableReaderBase*>(table.get());
      ASSERT_NE(view, nullptr);
      ASSERT_EQ(json::parse(view->ToWebViewString({{"html", false}}))["pubseq"], 2);
      for (const char* key : {"key", "ghost"}) {
        PinnableSlice value;
        GetContext get_context(
            options.comparator, nullptr, nullptr, nullptr, GetContext::kNotFound,
            key, &value, nullptr, nullptr, nullptr, true, nullptr, nullptr);
        InternalKey ikey(key, kMaxSequenceNumber, kTypeValue);
        ASSERT_OK(table->Get(ReadOptions(), ikey.Encode(), &get_context,
                             nullptr));
        const bool visible = key[0] == 'k';
        ASSERT_EQ(get_context.State(),
                  visible ? GetContext::kFound : GetContext::kNotFound);
        if (visible) {
          ASSERT_EQ(value.ToString(), "old");
        }
      }
    }
    SstFileReader standalone(options);
    ASSERT_OK(standalone.Open(fname));
    std::unique_ptr<Iterator> standalone_it(standalone.NewIterator(ReadOptions()));
    standalone_it->SeekToFirst();
    ASSERT_TRUE(standalone_it->Valid());
    ASSERT_EQ(standalone_it->key().ToString(), "key");
    ASSERT_EQ(standalone_it->value().ToString(), "old");
    standalone_it->Next();
    ASSERT_FALSE(standalone_it->Valid());
    ASSERT_OK(standalone_it->status());
    SstFileDumper dumper(options, fname, Temperature::kUnknown, 0,
                         true, false, false, EnvOptions(), true);
    ASSERT_OK(dumper.getStatus());
    ASSERT_OK(dumper.ReadSequential(false, 0, false, "", false, ""));
    ASSERT_EQ(dumper.GetReadNumber(), 1U);
  }
}

TEST_F(DBCsppCrashSafeTest, RecoveredTableCarriesRangeDels) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  options.cf_paths = {{dbname_, 0}};
  InternalKeyComparator icmp(options.comparator);
  ImmutableOptions ioptions(options);
  MutableCFOptions moptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  std::unique_ptr<MemTable> mem(
      new MemTable(icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1));
  ASSERT_OK(mem->Add(1, kTypeValue, "a", "1", nullptr));
  ASSERT_OK(mem->Add(2, kTypeValue, "d", "4", nullptr));
  // the range deletion is what covers "h", and its end key is exclusive
  ASSERT_OK(mem->AddRangeDel(3, "c", "h", nullptr));
  mem->MarkImmutable();
  // the flush thread reached ConvertToReadOnly() before the crash, which is
  // what persists the range deletion tree into the memtable's own file
  mem->MarkFlushed();
  const std::string published = MakeTableFileName(dbname_, 2);
  const std::string unpublished = MakeTableFileName(dbname_, 3);
  CopyFile(MakeTableFileName(dbname_, 1), published);
  CopyFile(MakeTableFileName(dbname_, 1), unpublished);
  mem.reset();

  IntTblPropCollectorFactories collectors;
  TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                          options.compression, options.compression_opts, 0,
                          kDefaultColumnFamilyName, 0);
  auto open_table = [&](uint64_t number, SequenceNumber largest_seqno) {
    const std::string path = TableFileName(options.cf_paths, number, 0);
    uint64_t file_size = 0;
    EXPECT_OK(env_->GetFileSize(path, &file_size));
    std::unique_ptr<FSRandomAccessFile> file;
    EXPECT_OK(env_->GetFileSystem()->NewRandomAccessFile(
        path, FileOptions(), &file, nullptr));
    auto reader = std::make_unique<RandomAccessFileReader>(std::move(file), path);
    EnvOptions env_options;
    TableReaderOptions tro(ioptions, options.prefix_extractor, env_options, icmp, 0);
    tro.largest_seqno = largest_seqno;
    std::unique_ptr<TableReader> table;
    EXPECT_OK(options.table_factory->NewTableReader(
        ReadOptions(), tro, std::move(reader), file_size, &table, true));
    return table;
  };
  auto table_rows = [](TableReader* table) {
    std::unique_ptr<InternalIterator> it(table->NewIterator(
        ReadOptions(), nullptr, nullptr, false, TableReaderCaller::kUserIterator));
    std::vector<std::string> keys;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      keys.push_back(ExtractUserKey(it->key()).ToString());
    }
    EXPECT_OK(it->status());
    return keys;
  };

  FileMetaData meta;
  meta.fd = FileDescriptor(2, 0, 0);
  meta.fd.smallest_seqno = 0;
  meta.fd.largest_seqno = 3;
  ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
      published, &meta, tbo));
  ASSERT_GT(meta.fd.GetFileSize(), 0U);
  ASSERT_EQ(meta.num_range_deletions, 1U);
  // as BlockBasedTableBuilder does, num_deletions includes range deletions
  ASSERT_EQ(meta.num_deletions, 1U);
  ASSERT_EQ(meta.smallest.user_key().ToString(), "a");
  // the end key "h" is beyond every row, and carries kMaxSequenceNumber as
  // RangeTombstone::SerializeEndKey() writes it
  ASSERT_EQ(meta.largest.user_key().ToString(), "h");
  ASSERT_EQ(GetInternalKeySeqno(meta.largest.Encode()), kMaxSequenceNumber);

  std::unique_ptr<TableReader> table = open_table(2, 3);
  std::unique_ptr<FragmentedRangeTombstoneIterator> rd(
      table->NewRangeTombstoneIterator(ReadOptions()));
  ASSERT_NE(rd, nullptr);
  rd->SeekToFirst();
  ASSERT_TRUE(rd->Valid());
  // key() is the internal key of the start key, start_key() the user key
  ASSERT_EQ(rd->key().ToString(),
            InternalKey("c", 3, kTypeRangeDeletion).Encode().ToString());
  ASSERT_EQ(rd->start_key().ToString(), "c");
  ASSERT_EQ(rd->end_key().ToString(), "h");
  ASSERT_EQ(rd->value().ToString(), "h");
  ASSERT_EQ(rd->seq(), 3U);
  rd->Next();
  ASSERT_FALSE(rd->Valid());
  // the rows are in the file too, the tombstone hides them above this level
  ASSERT_EQ(table_rows(table.get()), std::vector<std::string>({"a", "d"}));

  // a range deletion beyond the published sequence is hidden, exactly as the
  // unpublished user keys are
  FileMetaData hidden;
  hidden.fd = FileDescriptor(3, 0, 0);
  hidden.fd.smallest_seqno = 0;
  hidden.fd.largest_seqno = 2;
  ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
      unpublished, &hidden, tbo));
  ASSERT_GT(hidden.fd.GetFileSize(), 0U);
  // the counters above are counted over the pubseq-filtered view, so a hidden
  // tombstone is not counted; num_entries alone stays the unfiltered memtable
  // statistics count
  ASSERT_EQ(hidden.num_range_deletions, 0U);
  ASSERT_EQ(hidden.num_deletions, 0U);
  ASSERT_EQ(hidden.largest.user_key().ToString(), "d");
  std::unique_ptr<TableReader> hidden_table = open_table(3, 2);
  ASSERT_EQ(hidden_table->NewRangeTombstoneIterator(ReadOptions()), nullptr);
  ASSERT_EQ(table_rows(hidden_table.get()), std::vector<std::string>({"a", "d"}));
}

TEST_F(DBCsppCrashSafeTest, RecoveredTableRangeDelCountsAndBounds) {
  Close();
  struct Row {
    SequenceNumber seq;
    const char* key;
  };
  struct RangeDel {
    SequenceNumber seq;
    const char* start;
    const char* end;
  };
  struct Case {
    const char* name;
    std::vector<Row> rows;
    std::vector<RangeDel> rds;
    SequenceNumber pubseq;
    const char* smallest;
    const char* largest;
  };
  const std::vector<Case> cases = {
      {"all visible, rows between and after",
       {{1, "a"}, {2, "d"}},
       {{3, "c", "e"}, {4, "g", "i"}},
       4,
       "a",
       "i"},
      {"one tombstone beyond the published sequence",
       {{1, "a"}, {2, "d"}},
       {{3, "c", "h"}, {5, "m", "p"}},
       4,
       "a",
       "h"},
      {"range deletions and no rows at all",
       {},
       {{1, "c", "h"}},
       1,
       "c",
       "h"},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    // the expected view of the recovered file: the published sequence filters
    // the rows and the tombstones alike
    std::vector<std::string> rows, tombstones;
    for (const Row& row : c.rows) {
      if (row.seq <= c.pubseq) rows.push_back(row.key);
    }
    for (const RangeDel& rd : c.rds) {
      if (rd.seq > c.pubseq) continue;
      tombstones.push_back(std::string(rd.start) + "->" + rd.end + "@" +
                           std::to_string(rd.seq));
    }
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    Destroy(options);
    ASSERT_OK(env_->CreateDirIfMissing(dbname_));
    options.cf_paths = {{dbname_, 0}};
    InternalKeyComparator icmp(options.comparator);
    ImmutableOptions ioptions(options);
    MutableCFOptions moptions(options);
    WriteBufferManager wb(options.db_write_buffer_size);
    std::unique_ptr<MemTable> mem(
        new MemTable(icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1));
    for (const Row& row : c.rows) {
      ASSERT_OK(mem->Add(row.seq, kTypeValue, row.key, "v", nullptr));
    }
    for (const RangeDel& rd : c.rds) {
      ASSERT_OK(mem->AddRangeDel(rd.seq, rd.start, rd.end, nullptr));
    }
    mem->MarkImmutable();
    // the flush thread reached ConvertToReadOnly() before the crash, which is
    // what persists the range deletion tree into the memtable's own file
    mem->MarkFlushed();
    const std::string leftover = MakeTableFileName(dbname_, 2);
    CopyFile(MakeTableFileName(dbname_, 1), leftover);
    mem.reset();

    IntTblPropCollectorFactories collectors;
    TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                            options.compression, options.compression_opts, 0,
                            kDefaultColumnFamilyName, 0);
    FileMetaData meta;
    meta.fd = FileDescriptor(2, 0, 0);
    meta.fd.smallest_seqno = 0;
    meta.fd.largest_seqno = c.pubseq;
    ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
        leftover, &meta, tbo));
    ASSERT_GT(meta.fd.GetFileSize(), 0U);
    ASSERT_EQ(meta.num_range_deletions, tombstones.size());
    // as BlockBasedTableBuilder does, num_deletions includes range deletions
    ASSERT_EQ(meta.num_deletions, tombstones.size());
    ASSERT_EQ(meta.smallest.user_key().ToString(), c.smallest);
    ASSERT_EQ(meta.largest.user_key().ToString(), c.largest);
    for (const RangeDel& rd : c.rds) {
      if (rd.seq > c.pubseq) continue; // must not bound the file either
      if (c.smallest == std::string(rd.start)) {
        ASSERT_EQ(GetInternalKeySeqno(meta.smallest.Encode()), rd.seq);
      }
      // a range deletion ends the file's range with its exclusive end key, as
      // RangeTombstone::SerializeEndKey() writes it
      if (c.largest == std::string(rd.end)) {
        ASSERT_EQ(GetInternalKeySeqno(meta.largest.Encode()), kMaxSequenceNumber);
      }
    }

    uint64_t file_size = 0;
    ASSERT_OK(env_->GetFileSize(leftover, &file_size));
    std::unique_ptr<FSRandomAccessFile> file;
    ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
        leftover, FileOptions(), &file, nullptr));
    auto reader =
        std::make_unique<RandomAccessFileReader>(std::move(file), leftover);
    EnvOptions env_options;
    TableReaderOptions tro(ioptions, options.prefix_extractor, env_options, icmp,
                           0);
    tro.largest_seqno = c.pubseq;
    std::unique_ptr<TableReader> table;
    ASSERT_OK(options.table_factory->NewTableReader(
        ReadOptions(), tro, std::move(reader), file_size, &table, true));
    std::unique_ptr<InternalIterator> it(table->NewIterator(
        ReadOptions(), nullptr, nullptr, false, TableReaderCaller::kUserIterator));
    std::vector<std::string> keys;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      keys.push_back(ExtractUserKey(it->key()).ToString());
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(keys, rows);
    // the reader has no insert to count: its count is the file's property, and
    // its tombstone list is built from the range deletion tree
    ASSERT_EQ(table->GetTableProperties()->num_range_deletions, tombstones.size());
    std::unique_ptr<FragmentedRangeTombstoneIterator> listed(
        table->NewRangeTombstoneIterator(ReadOptions()));
    std::vector<std::string> found;
    if (listed) {
      for (listed->SeekToFirst(); listed->Valid(); listed->Next()) {
        found.push_back(listed->start_key().ToString() + "->" +
                        listed->end_key().ToString() + "@" +
                        std::to_string(listed->seq()));
      }
    }
    ASSERT_EQ(found, tombstones);
  }
}

TEST_F(CrashChild, DISABLED_RecoveredHiddenRecordsCompact) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  if (arg_ == "OSL") {
    SetupOsl(&options, true);
  }
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "keep", "old"));
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // These physical entries are beyond the published sequence and absent in WAL.
  ASSERT_OK(cfd->mem()->Add(2, kTypeValue, "keep", "ghost", nullptr));
  ASSERT_OK(cfd->mem()->Add(3, kTypeValue, "ghost", "unpublished", nullptr));
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, RecoveredHiddenRecordsCompact) {
  Close();
  for (const auto& config :
       {std::make_pair(false, -1), {false, 12}, {true, -1}, {true, 12},
        {false, 0}}) {
    const bool osl = config.first;
    const bool fail_lookup = config.second == 0;
    SCOPED_TRACE(osl);
    SCOPED_TRACE(config.second);
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    // Capacity is max_open_files - 10; capacity / 4 must be zero to avoid pinning.
    options.max_open_files = fail_lookup ? 12 : config.second;
    if (osl) {
      SetupOsl(&options, true);
    }
    ASSERT_TRUE(options.compaction_verify_record_count);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "RecoveredHiddenRecordsCompact", osl ? "OSL" : "CSPP"), 42);
    // Compaction writes ordinary tables while dispatch reads the recovered format.
    SidePluginRepo repo;
    repo.Put("default", Options().table_factory);
    repo.Put("converted", options.table_factory);
    options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
        "Dispatch", {{"default", "$default"}}, repo);
    DispatcherTableBackPatch(options.table_factory.get(), repo);
    ASSERT_OK(TryReopen(options));
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
    uint64_t physical_entries = 0;
    for (const auto& property : properties) {
      physical_entries += property.second->num_entries;
    }
    ASSERT_EQ(physical_entries, 3U);
    auto check_visible = [&] {
      std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
      it->SeekToFirst();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(it->key().ToString(), "keep");
      ASSERT_EQ(it->value().ToString(), "old");
      it->Next();
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
      ASSERT_EQ(Get("ghost"), "NOT_FOUND");
    };
    check_visible();
    // Overlap prevents a trivial move, forcing the record-count verification path.
    ASSERT_OK(Put("keep", "old"));
    ASSERT_OK(Flush());
    ASSERT_EQ(CountL0(db_), 2);
    auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
      ASSERT_EQ(file->fd.table_reader != nullptr, config.second == -1);
      if (config.second != -1) {
        TableCache::Evict(dbfull()->TEST_table_cache(), file->fd.GetNumber());
      }
    }
    std::atomic<int> unsupported{0}, find_table{0}, pinned_reader{0}, mismatch{0};
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("CompactionJob::VerifyRecordCount:Unsupported",
                      [&](void*) { unsupported++; });
    sync->SetCallBack("CompactionJob::VerifyRecordCount:FindTable",
                      [&](void*) { find_table++; });
    sync->SetCallBack("CompactionJob::VerifyRecordCount:PinnedReader",
                      [&](void*) { pinned_reader++; });
    sync->SetCallBack("CompactionJob::VerifyRecordCount:Mismatch", [&](void*) { mismatch++; });
    if (fail_lookup) {
      sync->SetCallBack("CompactionJob::VerifyRecordCount:FindTableStatus",
                       [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected reader lookup failure");
      });
    }
    sync->EnableProcessing();
    Status compact = db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
    sync->DisableProcessing();
    sync->ClearCallBack("CompactionJob::VerifyRecordCount:Unsupported");
    sync->ClearCallBack("CompactionJob::VerifyRecordCount:FindTable");
    sync->ClearCallBack("CompactionJob::VerifyRecordCount:PinnedReader");
    sync->ClearCallBack("CompactionJob::VerifyRecordCount:FindTableStatus");
    sync->ClearCallBack("CompactionJob::VerifyRecordCount:Mismatch");
    if (fail_lookup) {
      ASSERT_TRUE(compact.IsCorruption());
      ASSERT_NE(std::strstr(compact.getState(), "Compaction number of input keys"), nullptr);
      ASSERT_EQ(unsupported.load(), 0);
      ASSERT_GT(mismatch.load(), 0);
      ASSERT_GT(find_table.load(), 0);
      Close();
      continue;
    }
    ASSERT_OK(compact);
    ASSERT_GT(unsupported.load(), 0);
    ASSERT_EQ(mismatch.load(), 0);
    if (config.second == -1) {
      ASSERT_EQ(find_table.load(), 0);
      ASSERT_GT(pinned_reader.load(), 0);
    } else {
      ASSERT_GT(find_table.load(), 0);
    }
    ASSERT_EQ(CountL0(db_), 0);
    check_visible();
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, RecoveredTableIteratorUsesFileSequenceBound) {
  Close();
  for (bool osl : {false, true}) {
    for (bool reverse : {false, true}) {
      SCOPED_TRACE(osl ? "OSL" : "CSPP");
      SCOPED_TRACE(reverse);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      if (osl) SetupOsl(&options, true);
      if (reverse) options.comparator = ReverseBytewiseComparator();
      Destroy(options);
      ASSERT_OK(env_->CreateDirIfMissing(dbname_));
      options.cf_paths = {{dbname_, 0}};
      InternalKeyComparator icmp(options.comparator);
      ImmutableOptions ioptions(options);
      MutableCFOptions moptions(options);
      WriteBufferManager wb(options.db_write_buffer_size);
      auto mem = std::make_unique<MemTable>(
          icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1);
      std::vector<std::string> physical;
      for (const auto& entry : {std::make_pair("b", 1), {"d", 2}, {"b", 3},
                                {"d", 5}, {"c", 6}, {"b", 7}, {"a", 8},
                                {"z", 9}}) {
        ASSERT_OK(mem->Add(entry.second, kTypeValue, entry.first,
                           std::to_string(entry.second), nullptr));
        physical.push_back(
            InternalKey(entry.first, entry.second, kTypeValue).Encode().ToString());
      }
      auto less = [&](const std::string& a, const std::string& b) {
        return icmp.Compare(a, b) < 0;
      };
      std::sort(physical.begin(), physical.end(), less);
      mem->MarkImmutable();
      const std::string leftover = MakeTableFileName(dbname_, 2);
      CopyFile(MakeTableFileName(dbname_, 1), leftover);
      mem.reset();
      IntTblPropCollectorFactories collectors;
      TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                              options.compression, options.compression_opts, 0,
                              kDefaultColumnFamilyName, 0);
      FileMetaData meta;
      meta.fd = FileDescriptor(2, 0, 0);
      meta.fd.smallest_seqno = 0;
      meta.fd.largest_seqno = 4;
      ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
          leftover, &meta, tbo));
      const std::string fname = TableFileName(options.cf_paths, 2, 0);
      for (SequenceNumber limit : {SequenceNumber(0), SequenceNumber(4),
                                   SequenceNumber(9), kMaxSequenceNumber}) {
        SCOPED_TRACE(limit);
        std::unique_ptr<FSRandomAccessFile> file;
        ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
            fname, FileOptions(), &file, nullptr));
        auto reader = std::make_unique<RandomAccessFileReader>(std::move(file), fname);
        EnvOptions env_options;
        TableReaderOptions tro(ioptions, options.prefix_extractor, env_options,
                               icmp, 0);
        tro.largest_seqno = limit;
        if (osl) {
          const auto block = ReadMetaBlockE(
              reader.get(), meta.fd.GetFileSize(), 0x62546d654d4c534fULL,
              ioptions, "OffsetSkipList");
          ASSERT_EQ(block.data.size(), 48U);
          uint64_t pubseq;
          memcpy(&pubseq, block.data.data() + 40, sizeof(pubseq));
          ASSERT_EQ(pubseq, 4U);
        }
        std::unique_ptr<TableReader> table;
        ASSERT_OK(options.table_factory->NewTableReader(
            ReadOptions(), tro, std::move(reader), meta.fd.GetFileSize(),
            &table, true));
        const auto& compression = table->GetTableProperties()->compression_options;
        ASSERT_EQ(compression.substr(0, compression.find(';', 1)), ";pubseq:4");
        const auto* view = dynamic_cast<const TopTableReaderBase*>(table.get());
        ASSERT_NE(view, nullptr);
        ASSERT_EQ(json::parse(view->ToWebViewString({{"html", false}}))["pubseq"], 4);
        std::vector<std::string> expected;
        for (const auto& key : physical) {
          if (GetInternalKeySeqno(key) <= 4) expected.push_back(key);
        }
        for (bool use_arena : {false, true}) {
          SCOPED_TRACE(use_arena);
          Arena arena;
          auto destroy = [&](InternalIterator* p) {
            if (use_arena) p->~InternalIterator();
            else delete p;
          };
          std::unique_ptr<InternalIterator, decltype(destroy)> it(
              table->NewIterator(ReadOptions(), nullptr,
                                 use_arena ? &arena : nullptr, false,
                                 TableReaderCaller::kUserIterator), destroy);
          auto check = [&](size_t pos) {
            ASSERT_EQ(it->Valid(), pos < expected.size());
            if (it->Valid()) {
              ASSERT_EQ(it->key().ToString(), expected[pos]);
              ASSERT_EQ(it->value().ToString(),
                        std::to_string(GetInternalKeySeqno(expected[pos])));
            }
          };
          // Exercise every forward entry point, including the fast result API.
          for (int advance = 0; advance < 3; ++advance) {
            it->SeekToFirst();
            for (size_t i = 0; i < expected.size(); ++i) {
              check(i);
              ASSERT_TRUE(it->Valid());
              if (advance == 0) {
                it->Next();
              } else if (advance == 1) {
                ASSERT_EQ(it->NextAndCheckValid(), i + 1 < expected.size());
              } else {
                IterateResult result;
                ASSERT_EQ(it->NextAndGetResult(&result), i + 1 < expected.size());
                ASSERT_EQ(result.is_valid, i + 1 < expected.size());
                if (result.is_valid) {
                  ASSERT_EQ(result.key().ToString(), expected[i + 1]);
                }
              }
            }
            check(expected.size());
          }
          for (bool fast : {false, true}) {
            it->SeekToLast();
            for (size_t i = expected.size(); i > 0; --i) {
              check(i - 1);
              ASSERT_TRUE(it->Valid());
              if (fast) {
                ASSERT_EQ(it->PrevAndCheckValid(), i > 1);
              } else {
                it->Prev();
              }
            }
            check(expected.size());
          }
          auto* mem_it = static_cast<MemTableRep::Iterator*>(it.get());
          std::vector<std::string> targets = physical;
          for (const char* key : {"", "a", "b", "bb", "c", "d", "zz"}) {
            for (SequenceNumber seq : {SequenceNumber(0), SequenceNumber(4),
                                        kMaxSequenceNumber}) {
              targets.push_back(InternalKey(key, seq, kTypeValue).Encode().ToString());
            }
          }
          for (const auto& target : targets) {
            const size_t next = std::lower_bound(
                expected.begin(), expected.end(), target, less) - expected.begin();
            const size_t upper = std::upper_bound(
                expected.begin(), expected.end(), target, less) - expected.begin();
            const size_t prev = upper ? upper - 1 : expected.size();
            it->Seek(target);
            check(next);
            it->SeekForPrev(target);
            check(prev);
            std::string encoded;
            const char* memkey = EncodeKey(&encoded, target);
            mem_it->Seek(target, memkey);
            check(next);
            mem_it->SeekForPrev(target, memkey);
            check(prev);
          }
          if (osl) {
            for (int i = 0; i < 20; ++i) {
              mem_it->RandomSeek();
              if (it->Valid()) {
                ASSERT_LE(GetInternalKeySeqno(it->key()), 4U);
              }
            }
          }
        }
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, ConvertedTableUsesUnboundedHeaderSequence) {
  Close();
  for (bool osl : {false, true}) {
    for (bool file_mmap : {false, true}) {
      SCOPED_TRACE(osl ? "OSL" : "CSPP");
      SCOPED_TRACE(file_mmap);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      const char* js = file_mmap
          ? R"({"mem_cap":16777216,"convert_to_sst":"kFileMmap"})"
          : R"({"mem_cap":16777216,"convert_to_sst":"kDumpMem"})";
      if (osl) {
        options.memtable_factory = EasyNewMemTableRep("OffsetSkipList", js);
      } else {
        options.memtable_factory.reset(NewCSPPMemTabForPlain(js));
      }
      const SidePluginRepo repo;
      options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
          osl ? "OffsetSkipListTable" : "CSPPMemTabTable", json::parse(js), repo);
      Destroy(options);
      ASSERT_OK(env_->CreateDirIfMissing(dbname_));
      options.cf_paths = {{dbname_, 0}};
      InternalKeyComparator icmp(options.comparator);
      ImmutableOptions ioptions(options);
      MutableCFOptions moptions(options);
      WriteBufferManager wb(options.db_write_buffer_size);
      auto mem = std::make_unique<MemTable>(
          icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1);
      ASSERT_OK(mem->Add(1, kTypeValue, "a", "1", nullptr));
      ASSERT_OK(mem->Add(2, kTypeValue, "b", "2", nullptr));
      ASSERT_OK(mem->Add(3, kTypeValue, "b", "3", nullptr));
      mem->MarkImmutable();
      IntTblPropCollectorFactories collectors;
      TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                              options.compression, options.compression_opts, 0,
                              kDefaultColumnFamilyName, 0);
      FileMetaData meta;
      meta.fd = FileDescriptor(1, 0, 0);
      meta.fd.smallest_seqno = 1;
      meta.fd.largest_seqno = 3;
      ASSERT_OK(mem->ConvertToSST(&meta, tbo));
      ASSERT_GT(meta.fd.GetFileSize(), 0U);
      mem.reset();

      const std::string fname = TableFileName(options.cf_paths, 1, 0);
      if (!osl && !file_mmap) {
        const int fd = ::open(fname.c_str(), O_RDONLY);
        ASSERT_GE(fd, 0);
        terark::DFA_MmapHeader header{};
        const ssize_t read = ::pread(fd, &header, sizeof(header), 0);
        ::close(fd);
        ASSERT_EQ(read, static_cast<ssize_t>(sizeof(header)));
        uint32_t prefix[3];
        memcpy(prefix, header.reserved, sizeof(prefix));
        ASSERT_EQ(prefix[0], 0x50505343U);  // CSPP crash-safe magic.
        ASSERT_EQ(prefix[1], 0U);  // No WAL references in this conversion.
        ASSERT_EQ(prefix[2], 2U);  // num_user_keys: 'b' has two versions.
        // pubseq follows the 16-byte prefix and sixteen 24-byte WAL slots.
        uint64_t pubseq;
        memcpy(&pubseq, header.reserved + 400, sizeof(pubseq));
        ASSERT_EQ(pubseq, 0U);  // Unbounded ordinary conversion.
        ASSERT_GE(header.crc32cLevel, 1U);
        ASSERT_EQ(header.header_crc32,
                  terark::Crc32c_update(0, &header, sizeof(header) - 4));
      }
      const std::type_info* unfiltered_type = nullptr;
      for (SequenceNumber limit : {kMaxSequenceNumber, SequenceNumber(0),
                                   SequenceNumber(2), meta.fd.largest_seqno}) {
        std::unique_ptr<FSRandomAccessFile> file;
        ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
            fname, FileOptions(), &file, nullptr));
        auto reader = std::make_unique<RandomAccessFileReader>(std::move(file), fname);
        EnvOptions env_options;
        TableReaderOptions tro(ioptions, options.prefix_extractor, env_options,
                               icmp, 0);
        tro.largest_seqno = limit;
        if (osl) {
          const auto block = ReadMetaBlockE(
              reader.get(), meta.fd.GetFileSize(), 0x62546d654d4c534fULL,
              ioptions, "OffsetSkipList");
          ASSERT_EQ(block.data.size(), 48U);
          uint64_t pubseq;
          memcpy(&pubseq, block.data.data() + 40, sizeof(pubseq));
          ASSERT_EQ(pubseq, 0U);
        }
        std::unique_ptr<TableReader> table;
        ASSERT_OK(options.table_factory->NewTableReader(
            ReadOptions(), tro, std::move(reader), meta.fd.GetFileSize(),
            &table, true));
        const auto& compression = table->GetTableProperties()->compression_options;
        ASSERT_EQ(compression.find("pubseq:"), std::string::npos);
        ASSERT_EQ(compression.find("VisFilter:"), std::string::npos);
        const auto* view = dynamic_cast<const TopTableReaderBase*>(table.get());
        ASSERT_NE(view, nullptr);
        ASSERT_EQ(json::parse(view->ToWebViewString({{"html", false}}))["pubseq"],
                  "kMaxSequenceNumber");
        std::unique_ptr<InternalIterator> it(table->NewIterator(
            ReadOptions(), nullptr, nullptr, false,
            TableReaderCaller::kUserIterator));
        if (limit == kMaxSequenceNumber) {
          unfiltered_type = &typeid(*it);
        } else {
          ASSERT_NE(unfiltered_type, nullptr);
          // A caller's finite maximum must not select VisibleIter.
          ASSERT_EQ(typeid(*it), *unfiltered_type);
        }
        size_t count = 0;
        for (it->SeekToFirst(); it->Valid(); it->Next()) ++count;
        ASSERT_EQ(count, 3U);
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, CsppSelfMmapUnmapsWholeFile) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  options.cf_paths = {{dbname_, 0}};
  InternalKeyComparator icmp(options.comparator);
  ImmutableOptions ioptions(options);
  MutableCFOptions moptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  std::unique_ptr<MemTable> mem(new MemTable(
      icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1));
  ASSERT_OK(mem->Add(1, kTypeValue, "key", "value", nullptr));
  const std::string path = MakeTableFileName(dbname_, 2);
  CopyFile(MakeTableFileName(dbname_, 1), path);
  mem.reset();
  const int fd = ::open(path.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  terark::DFA_MmapHeader hdr{};
  ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
            static_cast<ssize_t>(sizeof(hdr)));
  ASSERT_EQ(::ftruncate(fd, hdr.file_size + 2 * ::sysconf(_SC_PAGESIZE)), 0);
  const size_t physical_size = hdr.file_size + 2 * ::sysconf(_SC_PAGESIZE);
  const auto original = hdr;
  std::vector<uint64_t> buffer((physical_size + 7) / 8);
  ASSERT_EQ(::pread(fd, buffer.data(), physical_size, 0),
            static_cast<ssize_t>(physical_size));
  auto check_unmapped = [&] {
    std::ifstream maps("/proc/self/maps");
    ASSERT_TRUE(maps.good());
    for (std::string line; std::getline(maps, line);) {
      EXPECT_EQ(line.find(path), std::string::npos) << "leaked mapping: " << line;
    }
  };
  for (int entry = 0; entry < 4; ++entry) {
    // self(path), self(fd), load(path), load(fd).
    for (int damage = 0; damage < 7; ++damage) {
      SCOPED_TRACE(entry);
      SCOPED_TRACE(damage);
      if (damage == 6 && entry < 2) continue;  // load-only format check.
      hdr = original;
      size_t length = physical_size;
      if (damage == 1) hdr.num_blocks = 0;  // finish_load_mmap failure.
      if (damage == 2) length = 0;
      if (damage == 3) length = sizeof(hdr) - 1;
      if (damage == 4) hdr.file_size = sizeof(hdr) - 1;
      if (damage == 5) hdr.file_size = physical_size + 1;
      if (damage == 6) hdr.magic[0] = '!';
      ASSERT_EQ(::ftruncate(fd, physical_size), 0);
      ASSERT_EQ(::pwrite(fd, buffer.data(), physical_size, 0),
                static_cast<ssize_t>(physical_size));
      ASSERT_EQ(::pwrite(fd, &hdr, sizeof(hdr), 0),
                static_cast<ssize_t>(sizeof(hdr)));
      ASSERT_EQ(::ftruncate(fd, length), 0);
      auto open = [&] {
        if (entry < 2) {
          terark::MainPatricia trie(0, 16 << 20,
                                    terark::Patricia::NoWriteReadOnly);
          if (entry == 0) trie.self_mmap(path);
          else trie.self_mmap(fd, false);
          EXPECT_EQ(trie.get_mmap().size(), original.file_size);
        } else {
          std::unique_ptr<terark::BaseDFA> trie(entry == 2
              ? terark::BaseDFA::load_mmap(path, false)
              : terark::BaseDFA::load_mmap(fd));
          EXPECT_EQ(trie->get_mmap().size(), original.file_size);
        }
      };
      if (damage == 0) {
        ASSERT_NO_THROW(open());
      } else {
        try {
          open();
          FAIL() << "expected invalid_argument";
        } catch (const std::invalid_argument& ex) {
          if ((entry == 0 || entry == 2) && damage >= 2 && damage <= 5) {
            EXPECT_NE(std::string(ex.what()).find(path), std::string::npos);
          }
        }
      }
      ASSERT_NE(::fcntl(fd, F_GETFD), -1);  // Caller retains its descriptor.
      check_unmapped();
    }
  }
  for (bool load : {false, true}) {
    for (int damage = 0; damage < 5; ++damage) {
      SCOPED_TRACE(load);
      SCOPED_TRACE(damage);
      auto* header = reinterpret_cast<terark::DFA_MmapHeader*>(buffer.data());
      *header = original;
      const void* data = buffer.data();
      size_t length = physical_size;
      if (damage == 1) { data = nullptr; length = 0; }
      if (damage == 2) length = sizeof(original) - 1;
      if (damage == 3) header->file_size = sizeof(original) - 1;
      if (damage == 4) header->file_size = physical_size + 1;
      buffer.back() = 0x87654321;
      auto borrow = [&] {
        if (load) {
          std::unique_ptr<terark::BaseDFA> trie(
              terark::BaseDFA::load_mmap_user_mem(data, length));
          ASSERT_NE(trie, nullptr);
          EXPECT_EQ(trie->get_mmap().size(), original.file_size);
        } else {
          terark::MainPatricia trie(0, 16 << 20,
                                    terark::Patricia::NoWriteReadOnly);
          trie.self_mmap_user_mem(data, length);
          EXPECT_EQ(trie.get_mmap().size(), original.file_size);
        }
      };
      if (damage == 0) {
        ASSERT_NO_THROW(borrow());
      } else {
        ASSERT_THROW(borrow(), std::invalid_argument);
      }
      // Borrowers neither free the buffer nor alter its logical or extra tail.
      ASSERT_EQ(header->file_size, damage == 3 ? sizeof(original) - 1
                                  : damage == 4 ? physical_size + 1
                                                : original.file_size);
      ASSERT_EQ(buffer.back(), 0x87654321U);
      buffer.back() = 0x12345678;
      ASSERT_EQ(buffer.back(), 0x12345678U);
    }
  }
  ::close(fd);
}

TEST_F(DBCsppCrashSafeTest, OslRecoveryUnmapsWholeFile) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  Destroy(options);
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  options.cf_paths = {{dbname_, 0}};
  InternalKeyComparator icmp(options.comparator);
  ImmutableOptions ioptions(options);
  MutableCFOptions moptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  std::unique_ptr<MemTable> mem(new MemTable(
      icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1));
  ASSERT_OK(mem->Add(1, kTypeValue, "key", "value", nullptr));
  const std::string leftover = MakeTableFileName(dbname_, 2);
  CopyFile(MakeTableFileName(dbname_, 1), leftover);
  mem.reset();
  IntTblPropCollectorFactories collectors;
  TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                          options.compression, options.compression_opts, 0,
                          kDefaultColumnFamilyName, 0);
  FileMetaData meta;
  meta.fd = FileDescriptor(2, 0, 0);
  meta.fd.smallest_seqno = 0;
  meta.fd.largest_seqno = 1;
  ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(
      leftover, &meta, tbo));
  std::ifstream maps("/proc/self/maps");
  ASSERT_TRUE(maps.good());
  const auto fname = TableFileName(options.cf_paths, 2, 0);
  for (std::string line; std::getline(maps, line);) {
    EXPECT_EQ(line.find(fname), std::string::npos) << "leaked mapping: " << line;
  }
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_SecondCrashSeed) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, true, arg_[1] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  DB* db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &db));
  ASSERT_OK(db->Put(WriteOptions(), "a", "1"));
  ASSERT_OK(static_cast<DBImpl*>(db)->TEST_SwitchMemtable());
  ASSERT_OK(db->Put(WriteOptions(), "b", "2"));
  ASSERT_OK(static_cast<DBImpl*>(db)->TEST_SwitchMemtable());
  ASSERT_OK(db->Put(WriteOptions(), "c", "3"));
  ::_exit(42);
}

TEST_F(CrashChild, DISABLED_SecondCrashRecover) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, true, arg_[1] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::ConvertToSST:InjectStatus", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("review: failed conversion");
      });
  SyncPoint::GetInstance()->SetCallBack(
      arg_[2] == '1' ? "DBImpl::Open:Opened"
                     : "DBImpl::RecoverLogFiles:BeforeReadWal",
      [](void*) { ::_exit(43); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* db = nullptr;
  DB::Open(options, dbname_, &db).PermitUncheckedError();
  ::_exit(17);
}
#endif

TEST_F(DBCsppCrashSafeTest, SecondCrashAfterConvertFailure) {
  Close();
  for (bool osl : {false, true}) {
    for (bool log_index : {false, true}) {
      for (bool after_open : {false, true}) {
        SCOPED_TRACE(osl ? "OSL" : "CSPP");
        SCOPED_TRACE(log_index);
        SCOPED_TRACE(after_open);
        Options options = BaseCrashSafeOptions(dbname_, true, log_index);
        if (osl) SetupOsl(&options, true);
        Destroy(options);
        const std::string child_options =
            std::to_string(osl) + std::to_string(log_index) +
            std::to_string(after_open);
        ASSERT_EQ(RunCrashChild(dbname_, "SecondCrashSeed", child_options), 42);
        ASSERT_GE(ListLeftovers(options, dbname_).size(), 3U);
        ASSERT_EQ(RunCrashChild(dbname_, "SecondCrashRecover", child_options), 43);
        PublishedSeqOnDisk rec;
        ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
        // Recovery does not invalidate a valid published cursor: registered
        // source files survive conversion failure and can be retried.
        ASSERT_EQ(rec.generation & 1, 0U);
        ASSERT_OK(TryReopen(options));
        EXPECT_EQ(Get("a"), "1");
        EXPECT_EQ(Get("b"), "2");
        EXPECT_EQ(Get("c"), "3");
        ASSERT_OK(Put("after", "recovery"));
        ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
        ASSERT_EQ(rec.generation & 1, 0U);
        Reopen(options);
        EXPECT_EQ(Get("a"), "1");
        EXPECT_EQ(Get("b"), "2");
        EXPECT_EQ(Get("c"), "3");
        EXPECT_EQ(Get("after"), "recovery");
        Close();
      }
    }
  }
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_PatriciaSingleWriterMmapConstructor) {
  const auto mode = static_cast<decltype(terark::Patricia::SingleThreadStrict)>(
      std::stoi(arg_));
  const std::string path = dbname_ + "/review-patricia-" + arg_;
  alignas(terark::MainPatricia) unsigned char storage[sizeof(terark::MainPatricia)];
  std::memset(storage, 0xa5, sizeof(storage));
  auto* trie = new (storage) terark::MainPatricia(
      4, 16 << 20, mode, terark::fstring(path));
  trie->~MainPatricia();
  ::_exit(0);
}
#endif

TEST_F(DBCsppCrashSafeTest, PatriciaSingleWriterMmapConstructor) {
  Close();
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  for (auto mode : {terark::Patricia::SingleThreadStrict,
                    terark::Patricia::SingleThreadShared,
                    terark::Patricia::OneWriteMultiRead}) {
    SCOPED_TRACE(int(mode));
    ASSERT_EQ(RunCrashChild(dbname_, "PatriciaSingleWriterMmapConstructor",
                            std::to_string(int(mode))), 0);
  }
}

TEST_F(DBCsppCrashSafeTest, RecoverOffDoesNotCreatePublishedSeq) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, false, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_TRUE(env_->FileExists(CrashSafePubSeqFileName(dbname_)).IsNotFound());
}

TEST_F(DBCsppCrashSafeTest, RecoverOnCreatesPublishedSeqAndFlushWalBuffer) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.manual_wal_flush = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_FALSE(dbfull()->GetDBOptions().manual_wal_flush);
  ASSERT_OK(Put("k", "v"));
  ASSERT_TRUE(dbfull()->WALBufferIsEmpty());
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.generation % 2, 0U);
  ASSERT_GT(rec.pubseq, 0U);
  ASSERT_GT(rec.wal_offset, 0U);
  Close();
  ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
}

TEST_F(DBCsppCrashSafeTest, SkipListRejectsRecoverAndUsesWalWhenDisabled) {
  Close();
  Options options = CurrentOptions();
  options.memtable_factory = std::make_shared<SkipListFactory>();
  options.memtable_crash_safe_recover = true;
  options.create_if_missing = true;
  Destroy(options);
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());
  ASSERT_EQ(db_, nullptr);
  options.memtable_crash_safe_recover = false;
  options.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("a", "1"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a"), "1");
}

#if !defined(OS_WIN)
static Options LogRefCrashOptions(const std::string& dbname,
                                  const std::string& config, bool idle = true) {
  Options options = BaseCrashSafeOptions(dbname, true, true);
  const bool osl = config[0] == 'O';
  const json params = {
      {"mem_cap", 16777216}, {"convert_to_sst", "kFileMmap"},
      {"token_use_idle", idle},
      {"log_ref_format", config[1] == 'P' ? "kPlainLogRef" : "kShortLogRef"}};
  options.memtable_factory = EasyNewMemTableRep(
      osl ? "OffsetSkipList" : "CSPPMemTab", params.dump());
  const SidePluginRepo repo;
  options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
      osl ? "OffsetSkipListTable" : "CSPPMemTabTable", params, repo);
  return options;
}

TEST_F(CrashChild, DISABLED_LogRefRangeDelsWithLongEndpoints) {
  Options options = LogRefCrashOptions(dbname_, arg_);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  const std::string begin = "c-" + std::string(64, 'c');
  const std::string end = "m-" + std::string(64, 'm');
  ASSERT_OK(child_db->Put(WriteOptions(), "a", std::string(128, 'a')));
  ASSERT_OK(child_db->Put(WriteOptions(), "d", std::string(128, 'd')));
  ASSERT_OK(child_db->Put(WriteOptions(), end, "exclusive end"));
  ASSERT_OK(child_db->Put(WriteOptions(), "z", "after range"));
  ASSERT_OK(child_db->DeleteRange(WriteOptions(), child_db->DefaultColumnFamily(), begin, end));
  // Exit without flushing or closing: recovery must convert the persisted
  // memtable, whose long range endpoint is a WAL reference in both formats.
  ::_exit(42);
}

class DBRangeDeletionRecoveryTest
    : public DBCsppCrashSafeTest,
      public testing::WithParamInterface<std::string> {};

INSTANTIATE_TEST_CASE_P(
    LogRefFormats, DBRangeDeletionRecoveryTest,
    ::testing::Values("CS", "CP", "OS", "OP"),
    [](const testing::TestParamInfo<std::string>& info) { return info.param; });

TEST_P(DBRangeDeletionRecoveryTest, RecoveredLogRefRangeDelsWithLongEndpoints) {
  Close();
  const std::string& config = GetParam();
  Options options = LogRefCrashOptions(dbname_, config);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "LogRefRangeDelsWithLongEndpoints", config), 42);
  ASSERT_FALSE(ListLeftovers(options, dbname_).empty());
  size_t converted = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::AfterConvertBeforeAddFile", [&](void*) { ++converted; });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status opened = TryReopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(opened);
  // A WAL-replay fallback could hide the missing recovery mapping bug.
  ASSERT_GT(converted, 0U);
  const std::string end = "m-" + std::string(64, 'm');
  ASSERT_EQ(Get("a"), std::string(128, 'a'));
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(Get(end), "exclusive end");
  ASSERT_EQ(Get("z"), "after range");
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  uint64_t range_deletions = 0;
  for (const auto& entry : properties) {
    range_deletions += entry.second->num_range_deletions;
  }
  ASSERT_EQ(range_deletions, 1U);
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(Get(end), "exclusive end");
  ASSERT_EQ(Get("z"), "after range");
  Close();
}

struct RangeDeletionHintCase {
  std::string config;
  bool idle;
  bool concurrent;
};

class DBRangeDeletionHintTest
    : public DBCsppCrashSafeTest,
      public testing::WithParamInterface<RangeDeletionHintCase> {};

static std::vector<RangeDeletionHintCase> RangeDeletionHintCases() {
  std::vector<RangeDeletionHintCase> cases;
  for (const std::string config : {"CN", "CS", "CP", "ON", "OS", "OP"}) {
    for (bool idle : {false, true}) {
      for (bool concurrent : {false, true}) {
        cases.push_back({config, idle, concurrent});
      }
    }
  }
  return cases;
}

INSTANTIATE_TEST_CASE_P(
    HintModes, DBRangeDeletionHintTest,
    ::testing::ValuesIn(RangeDeletionHintCases()),
    [](const testing::TestParamInfo<RangeDeletionHintCase>& info) {
      return info.param.config + "_Idle" + (info.param.idle ? "1" : "0") +
             "_Concurrent" + (info.param.concurrent ? "1" : "0");
    });

TEST_P(DBRangeDeletionHintTest, MixedRangeDeletionBatchPreservesHintToken) {
  Close();
  const auto& param = GetParam();
  Options options = LogRefCrashOptions(dbname_, param.config, param.idle);
  options.memtable_as_log_index = param.config[1] != 'N';
  options.allow_concurrent_memtable_write = param.concurrent;
  // A single writer otherwise takes the serial WriteGroup path in both modes.
  options.unordered_write = param.concurrent;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("d", "before range"));
  ASSERT_OK(Put("e", "exclusive end"));
  ASSERT_OK(Put("g", "deleted"));
  WriteOptions wo;
  wo.memtable_insert_hint_per_batch = true;
  WriteBatch batch;
  ASSERT_OK(batch.Put("a", "first point"));
  ASSERT_OK(batch.DeleteRange("c", "e"));
  ASSERT_OK(batch.Put("d", "after range"));
  ASSERT_OK(batch.DeleteRange("f", "h"));
  ASSERT_OK(batch.Put("z", "last point"));
  ASSERT_OK(db_->Write(wo, &batch));
  ASSERT_EQ(Get("a"), "first point");
  ASSERT_EQ(Get("d"), "after range");
  ASSERT_EQ(Get("e"), "exclusive end");
  ASSERT_EQ(Get("g"), "NOT_FOUND");
  ASSERT_EQ(Get("z"), "last point");
  ASSERT_OK(Flush());
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a"), "first point");
  ASSERT_EQ(Get("d"), "after range");
  ASSERT_EQ(Get("e"), "exclusive end");
  ASSERT_EQ(Get("g"), "NOT_FOUND");
  ASSERT_EQ(Get("z"), "last point");
  Close();
}

TEST_P(DBRangeDeletionHintTest, RangeOnlyBatchRequestsFlush) {
  Close();
  const auto& param = GetParam();
  Options options = LogRefCrashOptions(dbname_, param.config, param.idle);
  options.memtable_as_log_index = param.config[1] != 'N';
  options.allow_concurrent_memtable_write = param.concurrent;
  options.unordered_write = param.concurrent;
  options.memtable_max_range_deletions = 2;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  auto* mem = cfd->mem();
  WriteOptions wo;
  wo.protection_bytes_per_key = 8;
  ASSERT_OK(db_->DeleteRange(wo, db_->DefaultColumnFamily(), "a", "c"));
  ASSERT_FALSE(mem->ShouldScheduleFlush());

  // No point insert registers a hint or runs another flush check.
  ASSERT_OK(db_->DeleteRange(wo, db_->DefaultColumnFamily(), "b", "d"));
  ASSERT_EQ(2U, mem->num_range_deletes());
  if (param.concurrent) {
    // The batch already scheduled the flush. The next write switches memtables.
    ASSERT_OK(db_->Put(wo, "trigger", "value"));
    ASSERT_EQ(0U, cfd->mem()->num_range_deletes());
  } else {
    ASSERT_TRUE(mem->ShouldScheduleFlush());
  }
  Close();
}

static Options PersistentStatsOptions(const std::string& dbname, const std::string& config) {
  Options options = BaseCrashSafeOptions(dbname, true, config[1] != 'N');
  options.cf_paths = {{dbname, 0}};
  const bool osl = config[0] == 'O';
  const json params = {
      {"mem_cap", 16777216}, {"convert_to_sst", "kFileMmap"},
      {"enable_gc", config[2] == 'E'},
      {"log_ref_format", config[1] == 'S' ? "kShortLogRef" : "kPlainLogRef"}};
  options.memtable_factory = EasyNewMemTableRep(
      osl ? "OffsetSkipList" : "CSPPMemTab", params.dump());
  const SidePluginRepo repo;
  options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
      osl ? "OffsetSkipListTable" : "CSPPMemTabTable", params, repo);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  return options;
}

TEST_F(CrashChild, DISABLED_PersistentMemTableStats) {
  Options options = PersistentStatsOptions(dbname_, arg_);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  std::mutex gate;
  std::condition_variable ready_cv;
  size_t ready = 0;
  const bool exited = arg_[2] == 'E';
  const bool window = arg_[2] == 'B' || arg_[2] == 'A';
  const size_t value_size = arg_[2] == 'T' || arg_[2] == 'F' ? 600 * 1024 : 128;
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  auto write = [&](int id) {
    WriteOptions wo;
    wo.memtable_insert_hint_per_batch = id == 1;
    const std::string prefix = std::to_string(id);
    const bool check_memory = arg_[2] == 'T' || arg_[2] == 'F';
    size_t memory_before = 0;
    if (check_memory) {
      // Warm this writer's TLS allocation before measuring WAL-cache growth.
      ASSERT_OK(child_db->Put(wo, prefix + "dup", ""));
      memory_before = cfd->mem()->ApproximateMemoryUsage();
    }
    WriteBatch batch;
    if (!check_memory) {
      ASSERT_OK(batch.Put(prefix + "dup", ""));
    }
    ASSERT_OK(batch.Put(prefix + "dup", std::string(value_size, 'v')));
    ASSERT_OK(batch.Delete(prefix + "del"));
    ASSERT_OK(batch.SingleDelete(prefix + "one"));
    ASSERT_OK(batch.Put(prefix + "last", "v"));
    ASSERT_OK(child_db->Write(wo, &batch));
    ASSERT_OK(child_db->Merge(wo, prefix + "mer", "m"));
    if (check_memory) {
      const size_t memory_after = cfd->mem()->ApproximateMemoryUsage();
      ASSERT_GE(memory_after, memory_before + value_size);
      ASSERT_LT(memory_after, memory_before + value_size + 64 * 1024);
    }
    std::unique_lock<std::mutex> lock(gate);
    ready++;
    ready_cv.notify_all();
    if (!exited) {
      ready_cv.wait(lock, [] { return false; });  // TLS remains live at _exit.
    }
  };
  std::thread first(write, 0);
  {
    std::unique_lock<std::mutex> lock(gate);
    ready_cv.wait(lock, [&] { return ready == 1; });
  }
  if (exited) first.join();
  const std::string active = MakeTableFileName(dbname_, cfd->mem()->GetFileNumber());
  ASSERT_OK(WriteStringToFile(options.env, active, dbname_ + "/stats-active"));
  if (window) {
    SyncPoint::GetInstance()->SetCallBack(
        arg_[2] == 'B' ? "MemTableStats::BeforePublish"
                       : "MemTableStats::AfterPublish",
        [](void*) { ::_exit(42); });
    SyncPoint::GetInstance()->EnableProcessing();
    std::thread next([&] {
      ASSERT_OK(child_db->Put(WriteOptions(), "never-counted", "v"));
    });
    next.join();
    ::_exit(1);  // The first insertion must reach the publication hook.
  }
  std::thread second(write, 1);
  {
    std::unique_lock<std::mutex> lock(gate);
    ready_cv.wait(lock, [&] { return ready == 2; });
  }
  if (exited) second.join();
  // Independent oracle: each writer has six entries, two deletions, one merge,
  // 25 user-key bytes plus six tags, and value_size + 2 real value bytes.
  ASSERT_EQ(cfd->mem()->num_entries(), 12U);
  ASSERT_EQ(cfd->mem()->num_deletes(), 4U);
  ASSERT_EQ(cfd->mem()->num_merges(), 2U);
  ASSERT_EQ(cfd->mem()->raw_key_size(), 146U);
  ASSERT_EQ(cfd->mem()->raw_value_size(), 2 * (value_size + 2));
  if (arg_[2] == 'F') {
    FlushOptions flush;
    flush.wait = true;
    ASSERT_OK(child_db->Flush(flush));
    ColumnFamilyMetaData meta;
    child_db->GetColumnFamilyMetaData(&meta);
    ASSERT_EQ(meta.blob_files.size(), 1U);
    ASSERT_EQ(meta.blob_files[0].total_blob_count, 2U);
    ASSERT_EQ(meta.blob_files[0].total_blob_bytes, 2 * value_size);
  }
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, PersistentWalStatsNormalConversion) {
  Close();
  for (const char* config : {"CPF", "OPF"}) {
    SCOPED_TRACE(config);
    Options options = PersistentStatsOptions(dbname_, config);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "PersistentMemTableStats", config), 42);
  }
}

TEST_F(CrashChild, DISABLED_InterruptedWalStatsRecovery) {
  Options options = PersistentStatsOptions(dbname_, arg_);
  std::string active;
  ASSERT_OK(ReadFileToString(options.env, dbname_ + "/stats-active", &active));
  uint64_t file_number;
  FileType file_type;
  ASSERT_TRUE(ParseFileName(active.substr(active.find_last_of('/') + 1), &file_number, &file_type));
  InternalKeyComparator icmp(options.comparator);
  ImmutableOptions ioptions(options);
  MutableCFOptions moptions(options);
  IntTblPropCollectorFactories collectors;
  TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                          options.compression, options.compression_opts, 0,
                          kDefaultColumnFamilyName, 0);
  uint64_t next_blob = 800000;
  tbo.generate_file_no = [&] { return next_blob++; };
  tbo.add_blob_file = [](BlobFileAddition) {};
  const char* hooks[] = {"MemTableStats::RecoverWals:AfterReset",
                         "MemTableStats::RecoverWals:AfterCount",
                         "MemTableStats::RecoverWals:AfterBytes",
                         "MemTableStats::RecoverWals:AfterNode"};
  SyncPoint::GetInstance()->SetCallBack(hooks[arg_[3] - '0'], [](void*) { ::_exit(42); });
  SyncPoint::GetInstance()->EnableProcessing();
  FileMetaData meta;
  meta.fd = FileDescriptor(file_number, 0, 0);
  meta.fd.largest_seqno = kMaxSequenceNumber;
  ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(active, &meta, tbo));
  ::_exit(1);  // Each selected hook must interrupt actual WAL aggregation.
}

TEST_F(DBCsppCrashSafeTest, PersistentMemTableStatsSurviveWriterLifetime) {
  Close();
  for (const char* config : {"CNL", "CNE", "CPL", "CPE", "CSL", "CSE",
                             "ONL", "ONE", "OPL", "OPE", "OSL", "OSE",
                             "CNB", "CNA", "ONB", "ONA", "CPT", "OPT"}) {
    SCOPED_TRACE(config);
    Options options = PersistentStatsOptions(dbname_, config);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "PersistentMemTableStats", config), 42);
    std::string active;
    ASSERT_OK(ReadFileToString(env_, dbname_ + "/stats-active", &active));
    if (config[1] == 'P' && (config[2] == 'T' || config[2] == 'E')) {
      // Two writers: live after threshold reporting, or already exited.
      for (char boundary : {'0', '1', '2', '3'}) {
        ASSERT_EQ(RunCrashChild(dbname_, "InterruptedWalStatsRecovery",
                                std::string(config) + boundary), 42);
      }
    }
    const uint64_t batches = config[2] == 'B' || config[2] == 'A' ? 1 : 2;
    const uint64_t value_size = config[2] == 'T' ? 600 * 1024 : 128;
    uint64_t file_number;
    FileType file_type;
    ASSERT_TRUE(ParseFileName(active.substr(active.find_last_of('/') + 1),
                              &file_number, &file_type));
    ASSERT_EQ(file_type, kTableFile);
    FileMetaData meta;
    meta.fd = FileDescriptor(file_number, 0, 0);
    meta.fd.largest_seqno = batches * 6;
    InternalKeyComparator icmp(options.comparator);
    ImmutableOptions ioptions(options);
    MutableCFOptions moptions(options);
    IntTblPropCollectorFactories collectors;
    TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                            options.compression, options.compression_opts, 0,
                            kDefaultColumnFamilyName, 0);
    uint64_t next_blob = 900000;
    tbo.generate_file_no = [&] { return next_blob++; };
    std::vector<BlobFileAddition> blobs;
    tbo.add_blob_file = [&](BlobFileAddition blob) { blobs.push_back(blob); };
    // Every conversion rebuilds header totals from durable writer counters.
    for (int attempt = 0; attempt < 2; attempt++) {
      SCOPED_TRACE(attempt);
      blobs.clear();
      int recoveries = 0;
      SyncPoint::GetInstance()->SetCallBack(
          "MemTableStats::RecoverWals:AfterReset",
          [&](void*) { recoveries++; });
      SyncPoint::GetInstance()->EnableProcessing();
      Status s = options.memtable_factory->RecoverCrashSafeMemTableToSST(active, &meta, tbo);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearCallBack("MemTableStats::RecoverWals:AfterReset");
      ASSERT_OK(s);
      ASSERT_EQ(recoveries, 1);
      ASSERT_EQ(meta.num_entries, batches * 6);
      ASSERT_EQ(meta.num_deletions, batches * 2);
      ASSERT_EQ(meta.num_merges, batches);
      ASSERT_EQ(meta.raw_key_size, batches * 73);
      ASSERT_EQ(meta.raw_value_size, batches * (value_size + 2));
      ASSERT_EQ(blobs.size(), config[1] == 'N' ? 0U : 1U);
      for (const auto& blob : blobs) {
        ASSERT_EQ(blob.GetTotalBlobCount(), batches);
        ASSERT_EQ(blob.GetTotalBlobBytes(), batches * value_size);
      }
      if (config[1] != 'N') {
        const int fd = ::open(active.c_str(), O_RDONLY);
        ASSERT_GE(fd, 0);
        const size_t offset = config[0] == 'O'
            ? offsetof(terark::OSL_MmapHeader, reserved) + 2 * sizeof(uint32_t)
            : offsetof(terark::DFA_MmapHeader, reserved) + 4 * sizeof(uint32_t);
        uint64_t wal[3];  // fileno, cnt, bytes
        const ssize_t n = ::pread(fd, wal, sizeof(wal), offset);
        const int close_result = ::close(fd);
        ASSERT_EQ(n, static_cast<ssize_t>(sizeof(wal)));
        ASSERT_EQ(close_result, 0);
        ASSERT_EQ(wal[1], batches);
        ASSERT_EQ(wal[2], batches * value_size);
      }
      {
        // The recovered count covers every user key, with or without log refs:
        // a kFileMmap rep always has writer tokens.
        const int fd = ::open(active.c_str(), O_RDONLY);
        ASSERT_GE(fd, 0);
        // OSLRepHeader puts it behind log_ref, num_wals, 16 WAL slots and the
        // two list heads; CSPPCrashSafeHeader, behind the packed byte fields.
        const size_t offset = config[0] == 'O'
            ? offsetof(terark::OSL_MmapHeader, reserved) +
                  sizeof(uint32_t) * 2 +       // log_ref, num_wals
                  16 * 3 * sizeof(uint64_t) +  // WalSlot[16]
                  sizeof(uint32_t) * 2         // stats_head, range_del_head
            : offsetof(terark::DFA_MmapHeader, reserved) + 2 * sizeof(uint32_t);
        // OSL stores a 64-bit count, CSPP a 32-bit one.
        const size_t size =
            config[0] == 'O' ? sizeof(uint64_t) : sizeof(uint32_t);
        uint64_t num_user_keys = 0;
        const ssize_t n = ::pread(fd, &num_user_keys, size, offset);
        const int close_result = ::close(fd);
        ASSERT_EQ(n, static_cast<ssize_t>(size));
        ASSERT_EQ(close_result, 0);
        // dup, del, one, last and mer per writer; the second dup is a version.
        ASSERT_EQ(num_user_keys, batches * 5);
      }
      SstFileReader reader(options);
      ASSERT_OK(reader.Open(active));
      const auto properties = reader.GetTableProperties();
      ASSERT_EQ(properties->num_entries, batches * 6);
      ASSERT_EQ(properties->num_deletions, batches * 2);
      ASSERT_EQ(properties->num_merge_operands, batches);
      ASSERT_EQ(properties->raw_key_size, batches * 73);
      ASSERT_EQ(properties->raw_value_size, batches * (value_size + 2));
      if (config[1] != 'N') {
        const auto& compression = properties->compression_options;
        unsigned long long cnt, bytes;
        ASSERT_EQ(sscanf(compression.c_str() + compression.find(';') + 1,
                         "%*u:%*u:%llu:%llu", &cnt, &bytes), 2);
        ASSERT_EQ(cnt, batches);
        ASSERT_EQ(bytes, batches * value_size);
      }
    }  // Destroy the reader before recovering the same file again.
  }
}

TEST_F(DBCsppCrashSafeTest, PersistentMemTableStatsConcurrentAndDuplicateAdds) {
  Close();
  for (const char* config : {"CNE", "ONE"}) {
    SCOPED_TRACE(config);
    Options options = PersistentStatsOptions(dbname_, config);
    Destroy(options);
    ASSERT_OK(env_->CreateDirIfMissing(dbname_));
    InternalKeyComparator icmp(options.comparator);
    ImmutableOptions ioptions(options);
    MutableCFOptions moptions(options);
    WriteBufferManager wb(options.db_write_buffer_size);
    auto mem = std::make_unique<MemTable>(icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0, 1);
    constexpr size_t writers = 4, per_writer = 16;
    std::atomic<size_t> ready{0};
    std::atomic<bool> go{false};
    MemTablePostProcessInfo counters[writers];
    std::vector<std::thread> threads;
    for (size_t id = 0; id < writers; id++) {
      threads.emplace_back([&, id] {
        ready++;
        while (!go.load()) std::this_thread::yield();
        void* hint = nullptr;
        for (size_t i = 0; i < per_writer; i++) {
          std::string key(3, 'a');
          key[0] = char('a' + id);
          key[1] = char('A' + i);
          ASSERT_OK(mem->Add(id * per_writer + i + 1, kTypeValue, key,
                             std::string(128, 'v'), nullptr, true,
                             &counters[id], id % 2 ? &hint : nullptr));
        }
        mem->FinishHint(hint);
      });
    }
    while (ready.load() != writers) std::this_thread::yield();
    go.store(true);
    for (auto& thread : threads) thread.join();
    for (const auto& counter : counters) mem->BatchPostProcess(counter);
    ASSERT_OK(mem->Add(1000, kTypeValue, "dup", "v", nullptr));
    ASSERT_TRUE(mem->Add(1000, kTypeValue, "dup", "v", nullptr).IsTryAgain());
    // Four writers add distinct three-byte keys; the rejected duplicate adds
    // neither a record nor bytes to either the wrapper or persistent counters.
    constexpr uint64_t entries = writers * per_writer + 1;
    constexpr uint64_t key_bytes = entries * (3 + 8);
    constexpr uint64_t value_bytes = writers * per_writer * 128 + 1;
    ASSERT_EQ(mem->num_entries(), entries);
    ASSERT_EQ(mem->raw_key_size(), key_bytes);
    ASSERT_EQ(mem->raw_value_size(), value_bytes);
    mem->MarkImmutable();
    const std::string leftover = MakeTableFileName(dbname_, 2);
    CopyFile(MakeTableFileName(dbname_, 1), leftover);
    mem.reset();
    IntTblPropCollectorFactories collectors;
    TableBuilderOptions tbo(ioptions, moptions, icmp, &collectors,
                            options.compression, options.compression_opts, 0,
                            kDefaultColumnFamilyName, 0);
    FileMetaData meta;
    meta.fd = FileDescriptor(2, 0, 0);
    meta.fd.largest_seqno = 1000;
    ASSERT_OK(options.memtable_factory->RecoverCrashSafeMemTableToSST(leftover, &meta, tbo));
    ASSERT_EQ(meta.num_entries, entries);
    ASSERT_EQ(meta.num_deletions, 0U);
    ASSERT_EQ(meta.num_merges, 0U);
    ASSERT_EQ(meta.raw_key_size, key_bytes);
    ASSERT_EQ(meta.raw_value_size, value_bytes);
    SstFileReader reader(options);
    ASSERT_OK(reader.Open(leftover));
    const auto properties = reader.GetTableProperties();
    ASSERT_EQ(properties->num_entries, entries);
    ASSERT_EQ(properties->num_deletions, 0U);
    ASSERT_EQ(properties->num_merge_operands, 0U);
    ASSERT_EQ(properties->raw_key_size, key_bytes);
    ASSERT_EQ(properties->raw_value_size, value_bytes);
  }
}

TEST_F(CrashChild, DISABLED_LogRefRecoveryIgnoresCounters) {
  Options options = LogRefCrashOptions(dbname_, arg_);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  const size_t count = arg_[2] == 'L' ? 5000 : 3;
  for (size_t i = 0; i < count; ++i) {
    ASSERT_OK(child_db->Put(WriteOptions(), std::to_string(i % 2),
                            std::string(128, 'v')));
  }
  ASSERT_OK(child_db->Put(WriteOptions(), "inline", "v"));
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()
                  ->GetColumnFamilySet()->GetDefault();
  ASSERT_OK(WriteStringToFile(
      options.env, MakeTableFileName(dbname_, cfd->mem()->GetFileNumber()),
      dbname_ + "/active-file"));
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, LogRefRecoveryIgnoresCounters) {
  for (const char* config : {"CPS", "CPL", "CSS", "CSL",
                             "OPS", "OPL", "OSS", "OSL"}) {
    SCOPED_TRACE(config);
    Close();
    Options options = LogRefCrashOptions(dbname_, config);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "LogRefRecoveryIgnoresCounters", config), 42);
    const auto leftovers = ListLeftovers(options, dbname_);
    ASSERT_EQ(leftovers.size(), 2U);
    std::string active;
    ASSERT_OK(ReadFileToString(env_, dbname_ + "/active-file", &active));
    ASSERT_EQ(std::count(leftovers.begin(), leftovers.end(), active), 1);
    const int fd = ::open(active.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    // Recovery rebuilds header totals from durable writer counters.
    const size_t offset = config[0] == 'O'
        ? offsetof(terark::OSL_MmapHeader, reserved) + 2 * sizeof(uint32_t)
        : offsetof(terark::DFA_MmapHeader, reserved) + 4 * sizeof(uint32_t);
    uint64_t wal[3];  // fileno, cnt, bytes
    const ssize_t n = ::pread(fd, wal, sizeof(wal), offset);
    ASSERT_EQ(n, static_cast<ssize_t>(sizeof(wal)));
    if (config[2] == 'S') {
      // Deliberately clear header counters. Recovery must retain the real WAL
      // references and reconstruct totals from durable writer statistics.
      wal[1] = 0;
      wal[2] = 0;
      ASSERT_EQ(::pwrite(fd, wal, sizeof(wal), offset),
                static_cast<ssize_t>(sizeof(wal)));
    }
    ::close(fd);
    ASSERT_NE(wal[0], 0U);
    for (int reopen = 0; reopen < 2; ++reopen) {
      ASSERT_OK(TryReopen(options));
      ASSERT_GT(CountL0(db_), 0);
      ColumnFamilyMetaData cf_meta;
      db_->GetColumnFamilyMetaData(&cf_meta);
      ASSERT_EQ(cf_meta.blob_files.size(), 1U);
      const uint64_t count = config[2] == 'L' ? 5000 : 3;
      ASSERT_EQ(cf_meta.blob_files[0].total_blob_count, count);
      ASSERT_EQ(cf_meta.blob_files[0].total_blob_bytes, count * 128);
      ASSERT_EQ(Get("0"), std::string(128, 'v'));
      ASSERT_EQ(Get("1"), std::string(128, 'v'));
      ASSERT_EQ(Get("inline"), "v");
      Close();
    }
  }
}

TEST_F(CrashChild, DISABLED_LogRefRecoveryMultipleWals) {
  Options options = LogRefCrashOptions(dbname_, arg_);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  Options auxiliary = options;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(child_db->CreateColumnFamily(auxiliary, "rotate", &handle));
  auto* impl = static_cast<DBImpl*>(child_db);
  auto* cfd = impl->GetVersionSet()->GetColumnFamilySet()->GetColumnFamily(
      handle->GetID());
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(child_db->Put(WriteOptions(), std::to_string(i),
                            std::string(128, 'a' + i)));
    if (i != 2) {
      ASSERT_OK(impl->TEST_SwitchMemtable(cfd));
    }
  }
  // Only the auxiliary CF switches: all three WAL slots belong to one primary
  // memtable, exercising the parallel mapping array rather than three memtables.
  ::_exit(42);
}

TEST_F(DBCsppCrashSafeTest, LogRefRecoveryMultipleWals) {
  for (const char* config : {"CPS", "CSS", "OPS", "OSS"}) {
    SCOPED_TRACE(config);
    Close();
    Options options = LogRefCrashOptions(dbname_, config);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "LogRefRecoveryMultipleWals", config), 42);
    const auto leftovers = ListLeftovers(options, dbname_);
    // The empty rotating CF is now FileMmap too; its registered sources follow
    // the primary CF's earlier file number in the complete inventory.
    ASSERT_GE(leftovers.size(), 2U);
    ASSERT_OK(WriteStringToFile(env_, leftovers.front(), dbname_ + "/stats-active"));
    for (char boundary : {'0', '1', '2', '3'}) {
      ASSERT_EQ(RunCrashChild(dbname_, "InterruptedWalStatsRecovery",
                              std::string(config) + boundary), 42);
    }
    const int fd = ::open(leftovers.front().c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    uint32_t num_wals = 0;
    const bool is_osl = config[0] == 'O';
    // OSL keeps a 32-bit num_wals after the magic; CSPP packs it into a byte
    // at reserved + 5, right behind log_ref_format.
    const size_t num_wals_offset = is_osl
        ? offsetof(terark::OSL_MmapHeader, reserved) + sizeof(uint32_t)
        : offsetof(terark::DFA_MmapHeader, reserved) + 5;
    const size_t num_wals_size =
        is_osl ? sizeof(uint32_t) : sizeof(unsigned char);
    ASSERT_EQ(::pread(fd, &num_wals, num_wals_size, num_wals_offset),
              static_cast<ssize_t>(num_wals_size));
    ::close(fd);
    ASSERT_EQ(num_wals, 3U);
    for (int reopen = 0; reopen < 2; ++reopen) {
      ASSERT_OK(TryReopenWithColumnFamilies({"default", "rotate"}, options));
      ASSERT_EQ(CountL0(db_), 1);
      ColumnFamilyMetaData meta;
      db_->GetColumnFamilyMetaData(&meta);
      ASSERT_EQ(meta.blob_files.size(), 3U);
      for (const auto& blob : meta.blob_files) {
        ASSERT_EQ(blob.total_blob_count, 1U);
        ASSERT_EQ(blob.total_blob_bytes, 128U);
      }
      std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
      it->SeekToFirst();
      for (int i = 0; i < 3; ++i) {
        const std::string value(128, 'a' + i);
        ASSERT_EQ(Get(0, std::to_string(i)), value);
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(it->key().ToString(), std::to_string(i));
        ASSERT_EQ(it->value().ToString(), value);
        it->Next();
      }
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
      it.reset();
      Close();
    }
  }
}

TEST_F(CrashChild, DISABLED_ChangedFactoryWithOtherCfLeftover) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Options other = options;
  if (arg_ == "OSL") {
    SetupOsl(&options, true);
  } else {
    SetupOsl(&other, true);
  }
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(child_db->CreateColumnFamily(other, "other", &handle));
  ASSERT_OK(child_db->Put(WriteOptions(), "key", "primary"));
  ASSERT_OK(child_db->Put(WriteOptions(), handle, "key", "other"));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, ChangedFactoryWithOtherCfLeftoverUsesFullWal) {
  for (bool was_osl : {false, true}) {
    SCOPED_TRACE(was_osl);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (!was_osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "ChangedFactoryWithOtherCfLeftover",
                            was_osl ? "OSL" : "CSPP"), 1);
    // Both CFs now use the other's factory, so default's old leftover is absent.
    ASSERT_OK(TryReopenWithColumnFamilies({"default", "other"}, options));
    ASSERT_EQ(Get(0, "key"), "primary");
    ASSERT_EQ(Get(1, "key"), "other");
  }
}

TEST_F(CrashChild, DISABLED_OslLeftoverWithWriterLock) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  const std::string key = "locked-osl-key";
  ASSERT_OK(child_db->Put(WriteOptions(), key, "value"));
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()
                  ->GetColumnFamilySet()->GetDefault();
  const auto active = MakeTableFileName(dbname_, cfd->mem()->GetFileNumber());
  int fd = ::open(active.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  char data[4096];
  const ssize_t n = ::pread(fd, data, sizeof(data), 0);
  ASSERT_GT(n, 0);
  const char* p = std::search(data, data + n, key.begin(), key.end());
  ASSERT_NE(p, data + n);
  ASSERT_GE(p - data, 12);
  ASSERT_EQ(DecodeFixed32(p - 4), key.size());
  // ValueVec precedes the length-prefixed key. Simulate InsertDup holding its
  // lock while the published COW array is still available to readers.
  ASSERT_EQ(DecodeFixed32(p - 12), 1U);
  char locked_num[4];
  EncodeFixed32(locked_num, 0x80000001U);
  ASSERT_EQ(::pwrite(fd, locked_num, sizeof(locked_num), p - 12 - data), 4);
  ::close(fd);
  std::string value;
  ASSERT_OK(child_db->Get(ReadOptions(), key, &value));
  ASSERT_EQ(value, "value");
  std::unique_ptr<Iterator> it(child_db->NewIterator(ReadOptions()));
  it->SeekToFirst();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key(), key);
  ASSERT_EQ(it->value(), "value");
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, OslLeftoverWithWriterLock) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "OslLeftoverWithWriterLock"), 1);
  for (int i = 0; i != 2; ++i) {
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("locked-osl-key"), "value");
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->key(), "locked-osl-key");
    ASSERT_EQ(it->value(), "value");
    it.reset();
    Close();
  }
}

TEST_F(CrashChild, DISABLED_MixedDumpMemUsesFullWal) {
  Options options = BaseCrashSafeOptions(dbname_, false, false);
  const bool osl = arg_ == "OSL";
  if (osl) SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  Options dump = options;
  dump.memtable_factory = EasyNewMemTableRep(
      osl ? "OffsetSkipList" : "CSPPMemTab",
      R"({"mem_cap":16777216,"convert_to_sst":"kDumpMem"})");
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(child_db->CreateColumnFamily(dump, "dump", &handle));
  ASSERT_OK(child_db->Put(WriteOptions(), "mmap", "1"));
  ASSERT_OK(child_db->Put(WriteOptions(), handle, "dump", "2"));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, MixedDumpMemUsesFullWal) {
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, false, false);
    if (osl) SetupOsl(&options, true);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "MixedDumpMemUsesFullWal",
                            osl ? "OSL" : "CSPP"), 1);
    Options dump = options;
    dump.memtable_factory = EasyNewMemTableRep(
        osl ? "OffsetSkipList" : "CSPPMemTab",
        R"({"mem_cap":16777216,"convert_to_sst":"kDumpMem"})");
    ASSERT_OK(TryReopenWithColumnFamilies(
        {"default", "dump"}, std::vector<Options>{options, dump}));
    ASSERT_EQ(Get(0, "mmap"), "1");
    ASSERT_EQ(Get(1, "dump"), "2");
  }
}

TEST_F(CrashChild, DISABLED_CloseConvertsLeftovers) {
  ASSERT_EQ(arg_.size(), 2U);
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  if (arg_[0] == '1') SetupOsl(&options, true);
  options.atomic_flush = arg_[1] == '1';
  options.min_write_buffer_number_to_merge = 3;
  DB* db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &db));
  const auto closing_thread = std::this_thread::get_id();
  std::atomic<int> converts{0};
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::ConvertToSST:Status", [&](void*) {
        EXPECT_NE(std::this_thread::get_id(), closing_thread);
        converts.fetch_add(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db->Put(WriteOptions(), "k1", "v1"));
  ASSERT_OK(static_cast<DBImpl*>(db)->TEST_SwitchMemtable());
  ASSERT_OK(db->Put(WriteOptions(), "k2", "v2"));
  ASSERT_OK(db->Close());
  delete db;
  ASSERT_GE(converts.load(), 2);
  ASSERT_FALSE(HasFailure());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, CloseConvertsLeftovers) {
  Close();
  for (bool osl : {false, true}) {
    for (bool atomic : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(atomic);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      if (osl) SetupOsl(&options, true);
      options.atomic_flush = atomic;
      Destroy(options);
      ASSERT_EQ(RunCrashChild(dbname_, "CloseConvertsLeftovers",
                              std::to_string(osl) + std::to_string(atomic)), 0);
      ASSERT_EQ(ListLeftovers(options, dbname_).size(), 3U);
      for (const auto& path : ListLeftovers(options, dbname_))
        ASSERT_OK(env_->FileExists(path));
      ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("k1"), "v1");
      ASSERT_EQ(Get("k2"), "v2");
      ASSERT_GE(CountL0(db_), 1);
      Close();
      ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
      for (const auto& path : ListLeftovers(options, dbname_))
        ASSERT_OK(env_->FileExists(path));
    }
  }
}
#endif

TEST_F(DBCsppCrashSafeTest, AvoidFlushDuringShutdownKeepsRegisteredMemTable) {
  Close();
  for (bool osl : {false, true}) {
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&options, true);
    options.avoid_flush_during_shutdown = true;
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("k", "v"));
    const auto registered = ListLeftovers(options, dbname_);
    ASSERT_EQ(registered.size(), 2U);
    auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    for (auto* mem : {cfd->mem(), cfd->PeekPrecreatedMemtable()}) {
      ASSERT_NE(mem, nullptr);
      ASSERT_TRUE(mem->IsFileRegistered());
      const auto path = MakeTableFileName(dbname_, mem->GetFileNumber());
      ASSERT_EQ(std::count(registered.begin(), registered.end(), path), 1);
    }
    Close();
    ASSERT_EQ(ListLeftovers(options, dbname_), registered);
    for (const auto& path : registered) ASSERT_OK(env_->FileExists(path));
    ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
    options.avoid_flush_during_shutdown = false;
    std::atomic<int> converted{0};
    SyncPoint::GetInstance()->SetCallBack(
        "MemTableRep::ConvertToSST:After", [&](void*) { ++converted; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(converted.load(), 1);
    ASSERT_EQ(Get("k"), "v");
    ASSERT_EQ(CountL0(db_), 1);
    Close();
    for (const auto& path : ListLeftovers(options, dbname_))
      ASSERT_OK(env_->FileExists(path));

    // Second cycle: the reopen above converted the leftovers into L0 and
    // retired their inventory entries. Closing again with
    // avoid_flush_during_shutdown must leave a freshly registered MemTable
    // behind, so that this open converts it too. Were the retired inventory or
    // the post-recovery MemTable left unregistered, the cycle would silently
    // degrade to a full WAL replay: no error, no data loss, just the end of
    // crash-safe recovery for this DB.
    options.avoid_flush_during_shutdown = true;
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("k2", "v2"));
    auto* cfd2 = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    ASSERT_NE(cfd2->mem(), nullptr);
    ASSERT_TRUE(cfd2->mem()->IsFileRegistered());
    const auto before_second_close = ListLeftovers(options, dbname_);
    ASSERT_EQ(before_second_close.size(), registered.size());
    Close();
    ASSERT_EQ(ListLeftovers(options, dbname_), before_second_close);
    for (const auto& path : before_second_close)
      ASSERT_OK(env_->FileExists(path));
    ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
    converted.store(0);
    SyncPoint::GetInstance()->SetCallBack(
        "MemTableRep::ConvertToSST:After", [&](void*) { ++converted; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TryReopen(options));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(converted.load(), 1);
    ASSERT_EQ(Get("k"), "v");
    ASSERT_EQ(Get("k2"), "v2");
    ASSERT_EQ(CountL0(db_), 2);
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, AvoidFlushCloseReopenDoesNotProbeWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  int probes = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:ProbeWalFormat",
      [&probes](void*) { probes++; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(probes, 0);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, FreshSidecarProbesOnlyOlderWal) {
  Close();
  Options off = BaseCrashSafeOptions(dbname_, false, false);
  off.avoid_flush_during_shutdown = true;
  Destroy(off);
  ASSERT_OK(TryReopen(off));
  ASSERT_OK(Put("a", "1"));
  Close();
  Options on = BaseCrashSafeOptions(dbname_, true, false);
  on.avoid_flush_during_shutdown = true;
  std::vector<uint64_t> probed;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:ProbeWalFormat", [&probed](void* arg) {
        probed.push_back(*static_cast<uint64_t*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(on));
  ASSERT_EQ(probed.size(), 1U);
  ASSERT_OK(Put("b", "2"));
  Close();
  // A normal close retains registered sources, enabling prefix conversion.
  // Force full WAL replay here to exercise mixed old/new WAL format probing:
  // only WALs older than the fresh sidecar's kind boundary need inspection.
  const auto registered = ListLeftovers(on, dbname_);
  ASSERT_FALSE(registered.empty());
  ASSERT_OK(env_->DeleteFile(registered.front()));
  probed.clear();
  ASSERT_OK(TryReopen(on));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.kind_since_wal, 0U);
  ASSERT_EQ(probed.size(), 1U);
  ASSERT_LT(probed[0], rec.kind_since_wal);
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
}

TEST_F(DBCsppCrashSafeTest, ClassicWalToLogIndexWithoutSidecarIsNotSupported) {
  Close();
  std::string value(100000, '\0');
  for (size_t i = 0; i < value.size(); ++i) {
    value[i] = static_cast<char>('a' + i % 23);
  }
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl ? "OSL" : "CSPP");
    for (bool paranoid : {false, true}) {
      SCOPED_TRACE(paranoid);
      Options classic = BaseCrashSafeOptions(dbname_, false, false);
      if (osl) SetupOsl(&classic, true);
      classic.avoid_flush_during_shutdown = true;
      classic.paranoid_checks = paranoid;
      Destroy(classic);
      ASSERT_OK(TryReopen(classic));
      ASSERT_OK(Put("large", value));
      Close();
      ASSERT_TRUE(env_->FileExists(CrashSafePubSeqFileName(dbname_)).IsNotFound());

      Options log_index = classic;
      log_index.memtable_crash_safe_recover = true;
      log_index.memtable_as_log_index = true;
      for (int attempt = 0; attempt < 2; ++attempt) {
        const Status s = TryReopen(log_index);
        ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
        PublishedSeqOnDisk rec;
        ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
        ASSERT_EQ(rec.wal_offset_kind, 2U);
        ASSERT_EQ(rec.kind_since_wal, 0U);
        ASSERT_EQ(rec.generation & 1, 0U);
      }

      // Failed Open must not force KindPrep with the unestablished log-index
      // kind. Reopen in the original format without deleting the sidecar.
      classic.memtable_crash_safe_recover = true;
      ASSERT_OK(TryReopen(classic));
      ASSERT_EQ(Get("large"), value);
      PublishedSeqOnDisk rec;
      ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
      ASSERT_EQ(rec.wal_offset_kind, 1U);
      ASSERT_GT(rec.kind_since_wal, 0U);
      Close();

      // An established sidecar still permits the existing KindPrep switch.
      ASSERT_OK(TryReopen(log_index));
      ASSERT_EQ(Get("large"), value);
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, LogIndexWalWithoutSidecarRecoversAsClassic) {
  Close();
  const std::string value(100000, 'v');
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl ? "OSL" : "CSPP");
    Options options = BaseCrashSafeOptions(dbname_, false, true);
    if (osl) SetupOsl(&options, true);
    options.avoid_flush_during_shutdown = true;
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("large", value));
    Close();
    ASSERT_TRUE(env_->FileExists(CrashSafePubSeqFileName(dbname_)).IsNotFound());

    options.memtable_crash_safe_recover = true;
    options.memtable_as_log_index = false;
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("large"), value);
    Close();
  }
}

// Without check_wal_format, a WAL in the other format must not be dropped as a
// corrupted or torn tail, in any recovery mode.
TEST_F(DBCsppCrashSafeTest, WalFormatMismatchKeepsData) {
  Close();
  // The classic reader takes a log-index WAL below 28 KiB for a torn record,
  // and reports a checksum mismatch for a larger one. 0 leaves the WAL empty.
  for (size_t value_size : {size_t(0), size_t(100), size_t(100000)}) {
    SCOPED_TRACE(value_size);
    const std::string value(value_size, 'v');
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(log_index ? "log-index WAL" : "classic WAL");
      for (auto mode : {WALRecoveryMode::kTolerateCorruptedTailRecords,
                        WALRecoveryMode::kAbsoluteConsistency,
                        WALRecoveryMode::kPointInTimeRecovery,
                        WALRecoveryMode::kSkipAnyCorruptedRecords}) {
        SCOPED_TRACE(static_cast<int>(mode));
        for (bool paranoid : {false, true}) {
          SCOPED_TRACE(paranoid);
          Options options = BaseCrashSafeOptions(dbname_, false, log_index);
          options.avoid_flush_during_shutdown = true;
          Destroy(options);
          ASSERT_OK(TryReopen(options));
          if (value_size > 0) ASSERT_OK(Put("k", value));
          Close();
          Options other = BaseCrashSafeOptions(dbname_, false, !log_index);
          other.wal_recovery_mode = mode;
          other.paranoid_checks = paranoid;
          const Status s = TryReopen(other);
          if (value_size > 0 && !log_index) {
            // Log-index memtables cannot refer to a classic WAL.
            ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
            ASSERT_OK(TryReopen(options));
          } else {
            ASSERT_OK(s);
          }
          ASSERT_EQ(Get("k"), value_size > 0 ? value : "NOT_FOUND");
          Close();
        }
      }
    }
  }
}

TEST_F(CrashChild, DISABLED_WriteAndExit) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, arg_[1] == '1', arg_[2] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "deleted", std::string(100, 'd')));
  ASSERT_OK(child_db->Put(WriteOptions(), "crash", std::string(100, 'c')));
  ASSERT_OK(child_db->Delete(WriteOptions(), "deleted"));
  ::_exit(42);
}

// A process crash leaves the WAL without a clean end.
TEST_F(DBCsppCrashSafeTest, WalFormatMismatchAfterCrashKeepsData) {
  Close();
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl);
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(log_index);
      Options options = BaseCrashSafeOptions(dbname_, false, log_index);
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      ASSERT_EQ(RunCrashChild(dbname_, "WriteAndExit",
                              std::string(osl ? "1" : "0") + "0" +
                                  (log_index ? "1" : "0")), 42);
      Options other = options;
      other.memtable_as_log_index = !log_index;
      const Status s = TryReopen(other);
      if (log_index) {
        ASSERT_OK(s);
      } else {
        ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
        ASSERT_OK(TryReopen(options));
      }
      ASSERT_EQ(Get("crash"), std::string(100, 'c'));
      ASSERT_EQ(Get("deleted"), "NOT_FOUND");
      Close();
    }
  }
}

// Every kind of record in a log-index WAL, replayed into classic memtables.
// SkipList with BlockBasedTable is the setup for going back to RocksDB.
TEST_F(DBCsppCrashSafeTest, WalFormatMismatchReplaysEveryRecordType) {
  Close();
  const std::string large(100000, 'v');
  for (const char* target : {"CSPP", "OSL", "SkipList"}) {
    SCOPED_TRACE(target);
    Options options = BaseCrashSafeOptions(dbname_, false, true);
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    options.avoid_flush_during_shutdown = true;
    if (Slice(target) == "OSL") SetupOsl(&options, true);
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    CreateAndReopenWithCF({"one"}, options);
    for (int cf : {0, 1}) {
      ASSERT_OK(Put(cf, "large", large));
      ASSERT_OK(Put(cf, "small", "s"));
      ASSERT_OK(Put(cf, "empty", ""));
      ASSERT_OK(Put(cf, "deleted", large));
      ASSERT_OK(Delete(cf, "deleted"));
      ASSERT_OK(Put(cf, "single", large));
      ASSERT_OK(SingleDelete(cf, "single"));
      ASSERT_OK(Put(cf, "range1", large));
      ASSERT_OK(Put(cf, "range2", large));
      ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[cf], "range1", "range2"));
      ASSERT_OK(Merge(cf, "merged", std::string(100, 'a')));
      ASSERT_OK(Merge(cf, "merged", std::string(100, 'b')));
    }
    Close();
    Options other = options;
    other.memtable_as_log_index = false;
    const std::vector<std::string> cfs = {kDefaultColumnFamilyName, "one"};
    const bool skiplist = Slice(target) == "SkipList";
    if (skiplist) {
      other.memtable_factory = std::make_shared<SkipListFactory>();
      other.table_factory = Options().table_factory;
    }
    // Only a memtable without file mmap can open read-only.
    for (bool read_only : {true, false}) {
      if (read_only && !skiplist) continue;
      SCOPED_TRACE(read_only);
      if (read_only) {
        std::vector<ColumnFamilyDescriptor> descriptors;
        for (const auto& cf : cfs) descriptors.emplace_back(cf, other);
        ASSERT_OK(DB::OpenForReadOnly(other, dbname_, descriptors, &handles_, &db_));
      } else {
        ASSERT_OK(TryReopenWithColumnFamilies(cfs, other));
      }
      for (int cf : {0, 1}) {
        ASSERT_EQ(Get(cf, "large"), large);
        ASSERT_EQ(Get(cf, "small"), "s");
        ASSERT_EQ(Get(cf, "empty"), "");
        ASSERT_EQ(Get(cf, "deleted"), "NOT_FOUND");
        ASSERT_EQ(Get(cf, "single"), "NOT_FOUND");
        ASSERT_EQ(Get(cf, "range1"), "NOT_FOUND");
        ASSERT_EQ(Get(cf, "range2"), large);
        ASSERT_EQ(Get(cf, "merged"),
                  std::string(100, 'a') + "," + std::string(100, 'b'));
      }
      Close();
    }
  }
}

// A log-index WAL that recovery did not flush stays in front of classic ones.
TEST_F(DBCsppCrashSafeTest, WalFormatMismatchInOlderWalOnly) {
  Close();
  const std::string old_value(100, 'o'), new_value(100, 'n');
  Options log_index = BaseCrashSafeOptions(dbname_, false, true);
  log_index.avoid_flush_during_shutdown = true;
  Destroy(log_index);
  ASSERT_OK(TryReopen(log_index));
  const uint64_t old_wal = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Put("old", old_value));
  ASSERT_OK(Put("both", old_value));
  Close();
  Options classic = log_index;
  classic.memtable_as_log_index = false;
  ASSERT_OK(TryReopen(classic));
  const uint64_t new_wal = dbfull()->TEST_LogfileNumber();
  ASSERT_NE(old_wal, new_wal);
  ASSERT_OK(Put("both", new_value));
  ASSERT_OK(Put("new", new_value));
  Close();
  for (uint64_t wal : {old_wal, new_wal}) {
    ASSERT_OK(env_->FileExists(LogFileName(dbname_, wal)));
    bool is_log_index = false;
    ASSERT_OK(log::Reader::IsMemTableAsLogIndexFile(
        *env_->GetFileSystem(), LogFileName(dbname_, wal), &is_log_index));
    ASSERT_EQ(is_log_index, wal == old_wal);
  }
  ASSERT_OK(TryReopen(classic));
  ASSERT_EQ(Get("old"), old_value);
  ASSERT_EQ(Get("both"), new_value);
  ASSERT_EQ(Get("new"), new_value);
}

// A log-index WAL with a damaged prefix is not a classic WAL. Its corruption
// must be reported as before, and readable records must not be lost.
TEST_F(DBCsppCrashSafeTest, DamagedLogIndexWalKeepsCorruptionStatus) {
  Close();
  const std::string value(100, 'v');
  for (bool damage_record : {false, true}) {
    SCOPED_TRACE(damage_record);
    for (auto mode : {WALRecoveryMode::kTolerateCorruptedTailRecords,
                      WALRecoveryMode::kAbsoluteConsistency,
                      WALRecoveryMode::kPointInTimeRecovery,
                      WALRecoveryMode::kSkipAnyCorruptedRecords}) {
      SCOPED_TRACE(static_cast<int>(mode));
      Options options = BaseCrashSafeOptions(dbname_, false, true);
      options.avoid_flush_during_shutdown = true;
      options.wal_recovery_mode = mode;
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      const std::string wal =
          LogFileName(dbname_, dbfull()->TEST_LogfileNumber());
      ASSERT_OK(Put("k", value));
      Close();
      const size_t damaged = log::kRawLogPrefixSize +
                             (damage_record ? sizeof(log::RawRecHeader) : 0);
      ASSERT_OK(test::CorruptFile(env_, wal, 0, static_cast<int>(damaged),
                                  /*verify_checksum=*/false));
      const Status s = TryReopen(options);
      if (damage_record &&
          (mode == WALRecoveryMode::kTolerateCorruptedTailRecords ||
           mode == WALRecoveryMode::kAbsoluteConsistency)) {
        ASSERT_TRUE(s.IsCorruption()) << s.ToString();
      } else {
        ASSERT_OK(s);
        ASSERT_EQ(Get("k"), damage_record ? "NOT_FOUND" : value);
        Close();
      }
    }
  }
}

// After a power loss a WAL can be all zeros. That is an empty WAL, not a
// corrupted one, in either format.
TEST_F(DBCsppCrashSafeTest, ZeroFilledWalIsEmpty) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    for (auto mode : {WALRecoveryMode::kTolerateCorruptedTailRecords,
                      WALRecoveryMode::kAbsoluteConsistency,
                      WALRecoveryMode::kPointInTimeRecovery,
                      WALRecoveryMode::kSkipAnyCorruptedRecords}) {
      SCOPED_TRACE(static_cast<int>(mode));
      Options options = BaseCrashSafeOptions(dbname_, false, log_index);
      options.avoid_flush_during_shutdown = true;
      options.wal_recovery_mode = mode;
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      const std::string wal =
          LogFileName(dbname_, dbfull()->TEST_LogfileNumber());
      ASSERT_OK(Put("k", "v"));
      Close();
      ASSERT_OK(WriteStringToFile(env_, std::string(65536, '\0'), wal));
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("k"), "NOT_FOUND");
      Close();
    }
  }
}

TEST_F(DBCsppCrashSafeTest, WalFormatProbedOnlyWithoutReadableRecord) {
  Close();
  for (bool written : {false, true}) {
    SCOPED_TRACE(written);
    for (bool reopened : {false, true}) {
      SCOPED_TRACE(reopened);
      Options options = BaseCrashSafeOptions(dbname_, false, written);
      options.avoid_flush_during_shutdown = true;
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      ASSERT_OK(Put("k", "v"));
      Close();
      options.memtable_as_log_index = reopened;
      int probes = 0;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::RecoverLogFiles:ProbeWalFormat",
          [&probes](void*) { probes++; });
      SyncPoint::GetInstance()->EnableProcessing();
      const Status s = TryReopen(options);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_EQ(probes, written == reopened ? 0 : 1);
      if (s.ok()) {
        ASSERT_EQ(Get("k"), "v");
        Close();
      } else {
        ASSERT_TRUE(!written && reopened && s.IsNotSupported()) << s.ToString();
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, WalFormatMismatchKeepsPreparedTransaction) {
  Close();
  const std::string value(100, 'v');
  Options log_index = BaseCrashSafeOptions(dbname_, false, true);
  log_index.avoid_flush_during_shutdown = true;
  Destroy(log_index);
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(log_index, TransactionDBOptions(), dbname_, &txn_db));
  Transaction* txn = txn_db->BeginTransaction(WriteOptions());
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prepared", value));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Put(WriteOptions(), "plain", value));
  delete txn;
  delete txn_db;
  Options classic = log_index;
  classic.memtable_as_log_index = false;
  ASSERT_OK(TransactionDB::Open(classic, TransactionDBOptions(), dbname_, &txn_db));
  std::string read;
  ASSERT_OK(txn_db->Get(ReadOptions(), "plain", &read));
  ASSERT_EQ(read, value);
  ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepared", &read).IsNotFound());
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Commit());
  delete prepared[0];
  ASSERT_OK(txn_db->Get(ReadOptions(), "prepared", &read));
  ASSERT_EQ(read, value);
  delete txn_db;
}

// The MANIFEST of the first open with the option off still retires the files.
// The next one has no record that RocksDB rejects.
TEST_F(DBCsppCrashSafeTest, RecoverOffDropsMemTableTagsOnSecondOpen) {
  Close();
  const std::string value(100, 'v');
  const std::vector<std::string> cfs = {kDefaultColumnFamilyName, "one"};
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl);
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(log_index);
      Options on = BaseCrashSafeOptions(dbname_, true, log_index);
      if (osl) SetupOsl(&on, true);
      on.avoid_flush_during_shutdown = true;
      Destroy(on);
      ASSERT_OK(TryReopen(on));
      CreateAndReopenWithCF({"one"}, on);
      for (int cf : {0, 1}) ASSERT_OK(Put(cf, "on", value));
      Close();
      ASSERT_FALSE(ListLeftovers(on, dbname_).empty());
      ASSERT_TRUE(ManifestHasMemTableTags(env_, dbname_));

      Options off = on;
      off.memtable_crash_safe_recover = false;
      ASSERT_OK(TryReopenWithColumnFamilies(cfs, off));
      for (int cf : {0, 1}) ASSERT_EQ(Get(cf, "on"), value);
      Close();
      ASSERT_TRUE(ListLeftovers(off, dbname_).empty());
      ASSERT_OK(TryReopenWithColumnFamilies(cfs, off));
      for (int cf : {0, 1}) ASSERT_OK(Put(cf, "off", value));
      Close();
      ASSERT_FALSE(ManifestHasMemTableTags(env_, dbname_));

      // Turning it on again replays the whole WAL once, then tracks files.
      for (int round = 0; round < 2; ++round) {
        SCOPED_TRACE(round);
        ASSERT_OK(TryReopenWithColumnFamilies(cfs, on));
        for (int cf : {0, 1}) {
          ASSERT_EQ(Get(cf, "on"), value);
          ASSERT_EQ(Get(cf, "off"), value);
          ASSERT_EQ(Get(cf, "again"), round == 0 ? "NOT_FOUND" : value);
          ASSERT_OK(Put(cf, "again", value));
        }
        Close();
        ASSERT_FALSE(ListLeftovers(on, dbname_).empty());
        ASSERT_TRUE(ManifestHasMemTableTags(env_, dbname_));
      }
    }
  }
}

// Crash with the option on again, after the marker was dropped.
TEST_F(DBCsppCrashSafeTest, RecoverOnAgainAfterMarkerDroppedSurvivesCrash) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options on = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(on);
    ASSERT_OK(TryReopen(on));
    ASSERT_OK(Put("before", "1"));
    Close();
    Options off = on;
    off.memtable_crash_safe_recover = false;
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(TryReopen(off));
      Close();
    }
    ASSERT_FALSE(ManifestHasMemTableTags(env_, dbname_));
    ASSERT_EQ(RunCrashChild(dbname_, "WriteAndExit", log_index ? "011" : "010"), 42);
    ASSERT_FALSE(ListLeftovers(on, dbname_).empty());
    ASSERT_OK(TryReopen(on));
    ASSERT_EQ(Get("before"), "1");
    ASSERT_EQ(Get("crash"), std::string(100, 'c'));
    ASSERT_EQ(Get("deleted"), "NOT_FOUND");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, RecoverOffDeletesStaleSidecar) {
  Close();
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl);
    Options on = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) SetupOsl(&on, true);
    on.avoid_flush_during_shutdown = true;
    Destroy(on);
    ASSERT_OK(TryReopen(on));
    ASSERT_OK(Put("k", "v"));
    Close();
    ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
    ASSERT_FALSE(ListLeftovers(on, dbname_).empty());
    Options off = on;
    off.memtable_crash_safe_recover = false;
    ASSERT_OK(TryReopen(off));
    ASSERT_TRUE(env_->FileExists(CrashSafePubSeqFileName(dbname_)).IsNotFound());
    for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
      ASSERT_TRUE(cfd->GetMemTableFiles().empty());
    }
    ASSERT_TRUE(ListLeftovers(off, dbname_).empty());
    ASSERT_EQ(Get("k"), "v");
    Close();
    ASSERT_OK(TryReopen(off));
    for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
      ASSERT_TRUE(cfd->GetMemTableFiles().empty());
    }
    ASSERT_EQ(Get("k"), "v");
    Close();
  }
}

TEST_F(DBCsppCrashSafeTest, OddGenerationKindSwitchUsesKindPrep) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_TRUE(SetPublishedSeqGeneration(dbname_, rec.generation | 1));
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  int prep = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open::KindPrep:AfterOpenBeforeFlush",
      [&prep](void*) { prep++; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(log_index));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(prep, 1);
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, DirectDBImplOpenKindMismatchFails) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  std::vector<ColumnFamilyDescriptor> cfs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName, log_index)};
  std::vector<ColumnFamilyHandle*> handles;
  DB* db = nullptr;
  const Status s = DBImpl::Open(DBOptions(log_index), dbname_, cfs, &handles,
                                &db, false /*seq_per_batch*/,
                                true /*batch_per_txn*/);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(db, nullptr);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, OddGenerationPublishesEvenAfterWalRecovery) {
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    options.avoid_flush_during_shutdown = true;
    Destroy(options);
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("before", "recovery"));
    Close();
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_TRUE(SetPublishedSeqGeneration(dbname_, rec.generation | 1));
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("before"), "recovery");
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_EQ(rec.generation % 2, 0U);
    ASSERT_EQ(rec.pubseq, 0U);
#if !defined(__AVX__)
    int odd = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::PersistPublishedSequence:AfterOddGeneration", [&](void*) {
          PublishedSeqOnDisk in_progress;
          ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &in_progress));
          ASSERT_EQ(in_progress.generation % 2, 1U);
          ++odd;
        });
    SyncPoint::GetInstance()->EnableProcessing();
#endif
    ASSERT_OK(Put("after", "recovery"));
#if !defined(__AVX__)
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(odd, 1);
#endif
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_EQ(rec.generation % 2, 0U);
    ASSERT_EQ(rec.pubseq, dbfull()->GetLatestSequenceNumber());
    Close();
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("before"), "recovery");
    ASSERT_EQ(Get("after"), "recovery");
  }
}

TEST_F(DBCsppCrashSafeTest, LogIndexOffRecoverStillConverts) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("only", "recover"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("tail", "wal"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("only"), "recover");
  ASSERT_EQ(Get("tail"), "wal");
}

TEST_F(DBCsppCrashSafeTest, AtomicFlushCloseConverts) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
  for (const auto& path : ListLeftovers(options, dbname_))
    ASSERT_OK(env_->FileExists(path));
  ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
  ASSERT_GE(CountL0(db_), 1);
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_AtomicFlushAfterCommitExitConverts) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void* /*arg*/) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pub", "yes"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AtomicFlushAfterCommitExitConverts) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "AtomicFlushAfterCommitExitConverts"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("pub"), "yes");
  ASSERT_GE(CountL0(db_), 1);
}

TEST_F(CrashChild, DISABLED_AfterCommitExitConvertsAndReopens) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void* /*arg*/) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pub", "yes"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AfterCommitExitConvertsAndReopens) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "AfterCommitExitConvertsAndReopens"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("pub"), "yes");
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  ASSERT_EQ(metadata.levels[0].files.size(), 1U);
  ASSERT_TRUE(metadata.levels[0].files[0].marked_for_compaction);
}

// Non-AVX builds publish through the odd generation.
#if !defined(__AVX__)
TEST_F(CrashChild, DISABLED_AfterOddGenerationFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterOddGeneration",
      [](void* /*arg*/) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "odd", "wal"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AfterOddGenerationFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "AfterOddGenerationFallsBackToWal"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("odd"), "wal");
}
#endif  // !__AVX__

TEST_F(CrashChild, DISABLED_AfterWriteToWALBeforePublishKeepsWalTail) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Put(WriteOptions(), "tail", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AfterWriteToWALBeforePublishKeepsWalTail) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("first", "1"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "AfterWriteToWALBeforePublishKeepsWalTail"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("first"), "1");
  ASSERT_EQ(Get("tail"), "2");
}

TEST_F(CrashChild, DISABLED_ConvertInjectFailureFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "inj", "ok"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, ConvertInjectFailureFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "ConvertInjectFailureFallsBackToWal"), 1);
  SyncPoint::GetInstance()->EnableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::ConvertToSST:InjectStatus", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("inject convert");
      });
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("inj"), "ok");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(CrashChild, DISABLED_SeekInjectFailureStillConverts) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "seek", "ok"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, SeekInjectFailureStillConverts) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "SeekInjectFailureStillConverts"), 1);
  SyncPoint::GetInstance()->EnableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:InjectStatus", [](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("inject seek");
      });
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("seek"), "ok");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

class SeekFailureFS : public FileSystemWrapper {
 public:
  SeekFailureFS(const std::shared_ptr<FileSystem>& fs, std::string path,
                bool fail_read)
      : FileSystemWrapper(fs), path_(std::move(path)), fail_read_(fail_read) {}
  const char* Name() const override { return "SeekFailureFS"; }
  bool armed = false;
  int failures = 0;
  int wal_opens = 0;

  class File : public FSSequentialFileOwnerWrapper {
   public:
    File(std::unique_ptr<FSSequentialFile>&& file, SeekFailureFS* fs)
        : FSSequentialFileOwnerWrapper(std::move(file)), fs_(fs) {}
    IOStatus Read(size_t n, const IOOptions& opts, Slice* result, char* scratch,
                  IODebugContext* dbg) override {
      if (fs_->armed && fs_->fail_read_) {
        fs_->armed = false;
        IOStatus s = FSSequentialFileOwnerWrapper::Read(
            std::min<size_t>(n, 4), opts, result, scratch, dbg);
        if (!s.ok()) return s;
        fs_->failures++;
        return IOStatus::IOError("seek read failed after consuming bytes");
      }
      return FSSequentialFileOwnerWrapper::Read(n, opts, result, scratch, dbg);
    }
    IOStatus Skip(uint64_t n) override {
      IOStatus s = FSSequentialFileOwnerWrapper::Skip(n);
      if (s.ok() && n != 0 && fs_->armed && !fs_->fail_read_) {
        fs_->armed = false;
        fs_->failures++;
        return IOStatus::IOError("seek skip failed after advancing file");
      }
      return s;
    }
   private:
    SeekFailureFS* fs_;
  };

  IOStatus NewSequentialFile(const std::string& fname, const FileOptions& opts,
                            std::unique_ptr<FSSequentialFile>* file,
                            IODebugContext* dbg) override {
    IOStatus s = FileSystemWrapper::NewSequentialFile(fname, opts, file, dbg);
    if (s.ok() && fname == path_) {
      wal_opens++;
      *file = std::make_unique<File>(std::move(*file), this);
    }
    return s;
  }
 private:
  const std::string path_;
  const bool fail_read_;
};

TEST_F(CrashChild, DISABLED_SeekIOFailureReopensWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "prefix",
                          std::string(log::kBlockSize * 2, 'p')));
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish",
      [](void*) { ::_exit(42); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Put(WriteOptions(), "tail", "unpublished"));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, SeekIOFailureReopensWal) {
  Close();
  for (const std::string mode : {"read", "skip", "log-index"}) {
    SCOPED_TRACE(mode);
    Options options = BaseCrashSafeOptions(dbname_, true, mode == "log-index");
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "SeekIOFailureReopensWal", mode), 42);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    auto fs = std::make_shared<SeekFailureFS>(
        options.env->GetFileSystem(), LogFileName(options.wal_dir, rec.wal_number),
        mode == "read");
    auto fault_env = NewCompositeEnv(fs);
    options.env = fault_env.get();
    options.log_readahead_size = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before",
        [&](void*) { fs->armed = true; });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status s = TryReopen(options);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    if (s.ok()) {
      EXPECT_EQ(Get("prefix"), std::string(log::kBlockSize * 2, 'p'));
      EXPECT_EQ(Get("tail"), "unpublished");
    }
    Close();
    ASSERT_OK(s);
    ASSERT_EQ(fs->failures, 1);
    ASSERT_GE(fs->wal_opens, 2);
  }
}

TEST_F(DBCsppCrashSafeTest, TornStampKindZeroRestampsAndProbesWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.magic, 0x5145534255505343ULL);
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_TRUE(SetPublishedSeqWalOffsetKind(dbname_, 0));
  int probes = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:ProbeWalFormat",
      [&probes](void*) { probes++; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GT(probes, 0);
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(CrashChild, DISABLED_UninitializedPublishedSeqStillOpens) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MapPublishedSeqFile:AfterMmapBeforeStamp",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, UninitializedPublishedSeqStillOpens) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "UninitializedPublishedSeqStillOpens"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("after", "stamp"));
  ASSERT_EQ(Get("after"), "stamp");
}

TEST_F(CrashChild, DISABLED_ZeroPublishedSeqWithLeftoverFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "k", "v"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, ZeroPublishedSeqWithLeftoverFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "ZeroPublishedSeqWithLeftoverFallsBackToWal"), 1);
  const auto before = ListLeftovers(options, dbname_);
  ASSERT_FALSE(before.empty());
  ASSERT_TRUE(ZeroPublishedSeqFile(dbname_));
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
  for (const auto& path : before) {
    ASSERT_TRUE(env_->FileExists(path).IsNotFound());
  }
}

TEST_F(CrashChild, DISABLED_LogIndexSeekInjectKeepsUnpublishedWalTail) {
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Put(WriteOptions(), "b", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, LogIndexSeekInjectKeepsUnpublishedWalTail) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("a", "1"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "LogIndexSeekInjectKeepsUnpublishedWalTail"), 1);
  SyncPoint::GetInstance()->EnableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:InjectStatus", [](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("inject seek");
      });
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}
#endif  // !OS_WIN

TEST_F(DBCsppCrashSafeTest, TwoWriteQueuesWalTail) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("q", "1"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("q"), "1");
}

// Prepare consumes no sequence and does not advance the WAL cursor: the
// published cursor is clamped to the prepare's record position, which is
// exactly where the previous write ended. 2PC recovery rebuilds prepared
// transactions starting at that position.
TEST_F(DBCsppCrashSafeTest, TwoWriteQueuesPrepareKeepsSequence) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "k", "v"));
  PublishedSeqOnDisk before;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &before));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  PublishedSeqOnDisk after;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
  // EXPECT, not ASSERT: the transaction and the DB must still be cleaned up.
  EXPECT_EQ(after.pubseq, before.pubseq);
  EXPECT_EQ(after.wal_number, before.wal_number);
  EXPECT_EQ(after.wal_offset, before.wal_offset);
  ASSERT_OK(txn->Rollback());
  delete txn;
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, TwoWriteQueuesPrepareDoesNotRepublishStaleSequence) {
  Close();
  for (bool log_index : {false, true}) {
    for (bool pending : {false, true}) {
      SCOPED_TRACE(log_index);
      SCOPED_TRACE(pending);
      Options options = BaseCrashSafeOptions(dbname_, true, log_index);
      options.two_write_queues = true;
      options.avoid_flush_during_shutdown = true;
      Destroy(options);
      TransactionDBOptions txn_opts;
      txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
      TransactionDB* txn_db = nullptr;
      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      ASSERT_OK(txn_db->Put(WriteOptions(), "k", "v"));
      TransactionOptions to;
      to.skip_prepare = false;
      Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
      ASSERT_OK(txn->SetName("xid1"));
      ASSERT_OK(txn->Put("prep1", "v"));
      if (pending) {
        bool prepared = false;
        SyncPoint::GetInstance()->SetCallBack("MemTable::Add:Encoded", [&](void*) {
          ASSERT_OK(txn->Prepare());
          prepared = true;
        });
        SyncPoint::GetInstance()->EnableProcessing();
        WriteOptions wo;
        wo.protection_bytes_per_key = 8;  // Enables MemTable::Add:Encoded.
        ASSERT_OK(txn_db->Put(wo, "pending", "v"));
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_TRUE(prepared);
      } else {
        ASSERT_OK(txn->Prepare());
      }
      ASSERT_OK(txn->Commit());
      delete txn;
      // Commit has advanced pubseq beyond the previous Prepare's stage.
      txn = txn_db->BeginTransaction(WriteOptions(), to);
      ASSERT_OK(txn->SetName("xid2"));
      ASSERT_OK(txn->Put("prep2", "v"));
      ASSERT_OK(txn->Prepare());
      ASSERT_OK(txn->Commit());
      delete txn;
      std::string value;
      ASSERT_OK(txn_db->Get(ReadOptions(), "prep1", &value));
      ASSERT_EQ(value, "v");
      ASSERT_OK(txn_db->Get(ReadOptions(), "prep2", &value));
      ASSERT_EQ(value, "v");
      delete txn_db;
      std::string log;
      ASSERT_OK(ReadFileToString(env_, dbname_ + "/LOG", &log));
      EXPECT_EQ(log.find("PersistPublishedSequence seq "), std::string::npos);
    }
  }
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedSkipPrepare) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  Transaction* txn = txn_db->BeginTransaction(WriteOptions());
  ASSERT_OK(txn->Put("wc", "1"));
  ASSERT_OK(txn->Commit());
  delete txn;
  delete txn_db;
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("wc"), "1");
}

TEST_F(DBCsppCrashSafeTest, OslFileMmapRecoverRoundTrip) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("osl", "v"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("osl"), "v");
}

TEST_F(DBCsppCrashSafeTest, LogIndexHeaderHasWalRefWithoutRecover) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, false, true);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", std::string(64, 'v')));
  ASSERT_TRUE(ListLeftovers(options, dbname_).empty());
  const uint64_t number = dbfull()->GetVersionSet()->GetColumnFamilySet()
                              ->GetDefault()->mem()->GetFileNumber();
  const int fd = ::open(MakeTableFileName(dbname_, number).c_str(), O_RDONLY);
  ASSERT_GE(fd, 0);
  terark::DFA_MmapHeader hdr{};
  ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
            static_cast<ssize_t>(sizeof(hdr)));
  ::close(fd);
  const auto cs = reinterpret_cast<const unsigned char*>(hdr.reserved);
  ASSERT_EQ(reinterpret_cast<const uint32_t*>(cs)[0], 0x50505343U);
  ASSERT_NE(cs[4], 0);  // log_ref_format: the put carries a WAL reference.
  ASSERT_GT(cs[5], 0);  // num_wals
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_DisableWalIsForcedOff) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  std::atomic<int> hits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish", [&hits](void*) {
        if (hits.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pad", "p"));
  WriteOptions child_wo;
  child_wo.disableWAL = true;
  ASSERT_OK(child_db->Put(child_wo, "d", "4"));
  ::_exit(0);
}
#endif

TEST_F(DBCsppCrashSafeTest, DisableWalIsForcedOff) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("a", "1"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  const uint64_t wal_number = rec.wal_number;
  const uint64_t wal_offset = rec.wal_offset;
  const uint64_t pubseq = rec.pubseq;
  ASSERT_GT(wal_number, 0U);
  ASSERT_GT(wal_offset, 0U);
  WriteOptions wo;
  wo.disableWAL = true;
  ASSERT_OK(Put("b", "2", wo));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_number, wal_number);
  ASSERT_GT(rec.wal_offset, wal_offset);
  ASSERT_GT(rec.pubseq, pubseq);
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
#if !defined(OS_WIN)
  Close();
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("c", "3"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "DisableWalIsForcedOff"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("c"), "3");
  ASSERT_EQ(Get("pad"), "p");
  ASSERT_EQ(Get("d"), "4");
#endif
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_UnorderedWritePublishesPreviousWalCursor) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.unordered_write = true;
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pad", "p"));
  ASSERT_OK(child_db->Put(WriteOptions(), "d", "4"));
  ::_exit(1);
}
#endif

TEST_F(DBCsppCrashSafeTest, UnorderedWritePublishesPreviousWalCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.unordered_write = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("a", "1"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.pubseq, 0U);
  ASSERT_OK(Put("b", "2"));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.pubseq, 0U);
  ASSERT_GT(rec.wal_offset, 0U);
  const uint64_t after_b_seq = rec.pubseq;
  const uint64_t after_b_off = rec.wal_offset;
  ASSERT_OK(Put("c", "3"));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.pubseq, after_b_seq);
  ASSERT_GT(rec.wal_offset, after_b_off);
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
  ASSERT_EQ(Get("c"), "3");
#if !defined(OS_WIN)
  Close();
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("k", "0"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "UnorderedWritePublishesPreviousWalCursor"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "0");
  ASSERT_EQ(Get("pad"), "p");
  ASSERT_EQ(Get("d"), "4");
#endif
}

TEST_F(DBCsppCrashSafeTest, UnorderedWriteSyncFailureDoesNotBlockFlushOrClose) {
  Close();
  for (bool recover : {false, true}) {
    for (bool osl : {false, true}) {
      SCOPED_TRACE(recover);
      SCOPED_TRACE(osl);
      Options options = BaseCrashSafeOptions(dbname_, recover, false);
      if (osl) SetupOsl(&options, true);
      options.unordered_write = true;
      Destroy(options);
      auto fs = std::make_shared<FaultInjectionTestFS>(FileSystem::Default());
      auto fault_env = NewCompositeEnv(fs);
      options.env = fault_env.get();
      DB* raw_db = nullptr;
      ASSERT_OK(DB::Open(options, dbname_, &raw_db));
      std::unique_ptr<DB> db(raw_db);
      ASSERT_OK(db->Put(WriteOptions(), "seed", "value"));
      SyncPoint::GetInstance()->SetCallBack("DBImpl::SyncWAL:Begin", [&](void*) {
        fs->SetFilesystemActive(false, IOStatus::IOError("WAL sync failure"));
      });
      SyncPoint::GetInstance()->EnableProcessing();
      WriteOptions wo;
      wo.sync = true;
      Status s = db->Put(wo, "failed", "value");
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      fs->SetFilesystemActive(true);
      ASSERT_TRUE(s.IsIOError());
      // A WAL sync error stops the DB, but Flush and Close must still return.
      ASSERT_TRUE(db->Flush(FlushOptions()).IsIOError());
      ASSERT_TRUE(db->Close().IsIOError());
    }
  }
}

TEST_F(DBCsppCrashSafeTest, UnorderedWritePreReleaseFailureAccountsWholeGroup) {
  class FailPreRelease : public PreReleaseCallback {
   public:
    size_t calls = 0;
    Status Callback(SequenceNumber, bool, uint64_t, size_t, size_t total) override {
      EXPECT_EQ(total, 2U);
      ++calls;
      return Status::Busy("pre-release failure");
    }
  };
  for (bool recover : {false, true}) {
    for (bool osl : {false, true}) {
      SCOPED_TRACE(recover);
      SCOPED_TRACE(osl);
      Close();
      Options options = BaseCrashSafeOptions(dbname_, recover, false);
      if (osl) SetupOsl(&options, true);
      options.unordered_write = true;
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      ASSERT_OK(Put("seed", "value"));
      // Hold the leader until the other writer has joined the same group.
      FailPreRelease callback;
      SyncPoint::GetInstance()->LoadDependency({
          {"UnorderedWriteFailure:FollowerJoined", "UnorderedWriteFailure:Leader"}});
      SyncPoint::GetInstance()->SetCallBack(
          "WriteThread::JoinBatchGroup:Wait", [&callback](void* arg) {
            auto* w = static_cast<WriteThread::Writer*>(arg);
            w->pre_release_callback = &callback;
            if (w->state == WriteThread::STATE_GROUP_LEADER) {
              TEST_SYNC_POINT("UnorderedWriteFailure:Leader");
            } else {
              TEST_SYNC_POINT("UnorderedWriteFailure:FollowerJoined");
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      Status status[2];
      std::thread writers[2];
      for (size_t i = 0; i != 2; ++i) {
        writers[i] = std::thread([&, i] {
          WriteBatch batch;
          ASSERT_OK(batch.Put("failed" + std::to_string(i), "value"));
          status[i] = db_->Write(WriteOptions(), &batch);
        });
      }
      for (auto& writer : writers) writer.join();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      SyncPoint::GetInstance()->LoadDependency({});
      ASSERT_EQ(callback.calls, 1U);
      for (const auto& s : status) ASSERT_TRUE(s.IsBusy());
      ASSERT_EQ(Get("failed0"), "NOT_FOUND");
      ASSERT_EQ(Get("failed1"), "NOT_FOUND");
      ASSERT_OK(Put("after", "value"));
      ASSERT_OK(Put("tail", "value"));
      if (recover) {
        PublishedSeqOnDisk rec;
        ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
        ASSERT_EQ(rec.pubseq, db_->GetLatestSequenceNumber() - 1);
      }
      ASSERT_OK(Flush());
      ASSERT_OK(db_->Close());
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(Get("seed"), "value");
      ASSERT_EQ(Get("after"), "value");
      ASSERT_EQ(Get("tail"), "value");
    }
  }
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_PipelinedWriteUsesStagedWalCursor) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.enable_pipelined_write = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pad", "p"));
  ASSERT_OK(child_db->Merge(WriteOptions(), "m2", "y"));
  ASSERT_OK(child_db->Put(WriteOptions(), "d", "4"));
  ::_exit(1);
}
#endif

TEST_F(DBCsppCrashSafeTest, PipelinedWriteUsesStagedWalCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.enable_pipelined_write = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("a", "1"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.pubseq, 0U);
  {
    std::thread t1([&] { ASSERT_OK(Merge("m", "x")); });
    std::thread t2([&] { ASSERT_OK(Put("b", "2")); });
    t1.join();
    t2.join();
  }
  ASSERT_OK(Put("c", "3"));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.pubseq, 0U);
  ASSERT_GT(rec.wal_number, 0U);
  ASSERT_GT(rec.wal_offset, 0U);
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
  ASSERT_EQ(Get("c"), "3");
  ASSERT_EQ(Get("m"), "x");
#if !defined(OS_WIN)
  Close();
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("k", "0"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "PipelinedWriteUsesStagedWalCursor"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "0");
  ASSERT_EQ(Get("pad"), "p");
  ASSERT_EQ(Get("m2"), "y");
  ASSERT_EQ(Get("d"), "4");
#endif
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_LeftoverOnDbPathNotCfPaths0) {
  const std::string l0 = dbname_ + "/l0data";
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.db_paths = {{l0, 1ULL << 30}};
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "pad", "p"));
  ASSERT_OK(child_db->Put(WriteOptions(), "x", "1"));
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()
                  ->GetColumnFamilySet()->GetDefault();
  ASSERT_OK(WriteStringToFile(
      options.env, TableFileName(cfd->ioptions()->cf_paths,
                                cfd->mem()->GetFileNumber(), 0),
      dbname_ + "/active-file"));
  ::_exit(1);
}
#endif

TEST_F(DBCsppCrashSafeTest, LeftoverOnDbPathNotCfPaths0) {
  Close();
  const std::string l0 = dbname_ + "/l0data";
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.db_paths = {{l0, 1ULL << 30}};
  Destroy(options);
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  ASSERT_OK(env_->CreateDirIfMissing(l0));
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "0"));
  Close();
  ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
  for (const auto& path : ListLeftovers(options, dbname_))
    ASSERT_OK(env_->FileExists(path));
#if !defined(OS_WIN)
  ASSERT_EQ(RunCrashChild(dbname_, "LeftoverOnDbPathNotCfPaths0"), 1);
  auto leftovers_l0 = ListLeftovers(options, dbname_);
  ASSERT_EQ(leftovers_l0.size(), 2U);
  std::string active;
  ASSERT_OK(ReadFileToString(env_, dbname_ + "/active-file", &active));
  ASSERT_EQ(std::count(leftovers_l0.begin(), leftovers_l0.end(), active), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "0");
  ASSERT_EQ(Get("pad"), "p");
  ASSERT_EQ(Get("x"), "1");
  ASSERT_OK(env_->FileExists(active));
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  const auto matching = std::count_if(files.begin(), files.end(), [&](const auto& file) {
    return MakeTableFileName(file.db_path, file.file_number) == active;
  });
  ASSERT_EQ(matching, 1);
#endif
}

TEST_F(DBCsppCrashSafeTest, EmptyWriteUpdatesWalCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  const uint64_t pubseq = rec.pubseq;
  const uint64_t wal_number = rec.wal_number;
  const uint64_t wal_offset = rec.wal_offset;
  ASSERT_GT(pubseq, 0U);
  WriteBatch empty;
  ASSERT_OK(db_->Write(WriteOptions(), &empty));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.pubseq, pubseq);
  ASSERT_EQ(rec.wal_number, wal_number);
  ASSERT_GT(rec.wal_offset, wal_offset);
}

TEST_F(DBCsppCrashSafeTest, PublishedSeqFieldsAfterPut) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);  // kPhysical, stamped on create
  ASSERT_EQ(rec.pubseq, 0U);
  ASSERT_OK(Put("k", "v"));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.generation % 2, 0U);
  ASSERT_EQ(rec.pubseq, dbfull()->GetLatestSequenceNumber());
  ASSERT_GT(rec.wal_number, 0U);
  ASSERT_GT(rec.wal_offset, 0U);
  ASSERT_EQ(rec.wal_offset_kind, 1U);  // Persist does not rewrite kind
}

TEST_F(DBCsppCrashSafeTest, ExistingPublishedSeqKindPrepLogIndexAfterClassic) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  Close();
  ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(log_index));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(Get("k"), "v");
  ASSERT_GE(CountL0(db_), 1);
}

TEST_F(DBCsppCrashSafeTest, ExistingPublishedSeqKindPrepClassicAfterLogIndex) {
  Close();
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  Destroy(log_index);
  ASSERT_OK(TryReopen(log_index));
  ASSERT_OK(Put("k", "v"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  Close();
  ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
  Options classic = BaseCrashSafeOptions(dbname_, true, false);
  classic.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(classic));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_EQ(Get("k"), "v");
  ASSERT_GE(CountL0(db_), 1);
}

TEST_F(DBCsppCrashSafeTest, KindPrepSkippedWhenKindMatches) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  int prep = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open::KindPrep:AfterOpenBeforeFlush",
      [&](void*) { prep++; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(prep, 0);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, KindPrepFailureClearsDbPointer) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  options.memtable_as_log_index = true;
  options.error_if_exists = true;
  DB* db = reinterpret_cast<DB*>(uintptr_t(1));
  Status s = DB::Open(options, dbname_, &db);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(db, nullptr);
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_EasyMigrateKindPrep) {
  ASSERT_EQ(arg_.size(), 3U);
  const bool log_index = arg_[0] == '1';
  const bool txn = arg_[1] == '1';
  const bool recover = arg_[2] == '1';
  // EasyMigrate caches its config, so load it only in this fresh exec child.
  const std::string config = dbname_ + ".easy-migrate.json";
  ASSERT_EQ(::setenv("TOPLINGDB_EASY_MIGRATE_CONF", config.c_str(), 1), 0);
  Options options = BaseCrashSafeOptions(dbname_, recover, log_index);
  int prep = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open::KindPrep:AfterOpenBeforeFlush", [&](void*) { ++prep; });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* db = nullptr;
  if (txn) {
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, TransactionDBOptions(), dbname_,
                                  &txn_db));
    db = txn_db;
  } else {
    ASSERT_OK(DB::Open(options, dbname_, &db));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(prep, 1);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "k", &value));
  ASSERT_EQ(value, "v");
  ASSERT_OK(db->Put(WriteOptions(), "after", "switch"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, log_index ? 2U : 1U);
  ASSERT_OK(db->Close());
  delete db;
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, EasyMigrateKindPrep) {
  for (bool log_index : {false, true}) {
    for (bool txn : {false, true}) {
      for (bool recover : {false, true}) {
        const std::string mode = {char('0' + log_index), char('0' + txn),
                                  char('0' + recover)};
        SCOPED_TRACE(mode);
        Close();
        Options options = BaseCrashSafeOptions(dbname_, true, !log_index);
        options.avoid_flush_during_shutdown = true;
        Destroy(options);
        ASSERT_OK(TryReopen(options));
        ASSERT_OK(Put("k", "v"));
        // This convert-only table factory cannot BuildTable during 2PC replay.
        ASSERT_OK(Flush());
        Close();
        const std::string config = dbname_ + ".easy-migrate.json";
        const json conf = {
            {"DBOptions", {{"default", {{"memtable_crash_safe_recover", true},
                                        {"memtable_as_log_index", log_index}}}}},
            {"http", {{"auto_start_http", false}}}};
        ASSERT_OK(WriteStringToFile(env_, conf.dump(), config));
        ASSERT_EQ(RunCrashChild(dbname_, "EasyMigrateKindPrep", mode), 0);
        ASSERT_OK(env_->DeleteFile(config));
        options.memtable_as_log_index = log_index;
        ASSERT_OK(TryReopen(options));
        ASSERT_EQ(Get("k"), "v");
        ASSERT_EQ(Get("after"), "switch");
      }
    }
  }
}

TEST_F(CrashChild, DISABLED_KindPrepKeepsUnpublishedWalTail) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "b", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, KindPrepKeepsUnpublishedWalTail) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("a", "1"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "KindPrepKeepsUnpublishedWalTail"), 1);
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(log_index));
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
}

TEST_F(DBCsppCrashSafeTest, KindPrepAfterFlushBeforeClose) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_EQ(RunCrashChild(
                dbname_, "KindPrep", "DBImpl::Open::KindPrep:AfterFlushBeforeClose"),
            kKindPrepChildCrashed);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(log_index));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, KindPrepAfterCloseBeforeDeleteSidecar) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_EQ(RunCrashChild(
                dbname_, "KindPrep", "DBImpl::Open::KindPrep:AfterCloseBeforeDeleteSidecar"),
            kKindPrepChildCrashed);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_OK(TryReopen(log_index));
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(CrashChild, DISABLED_TransactionDBKindPrepClassicToLogIndex) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  Transaction* txn = txn_db->BeginTransaction(WriteOptions());
  ASSERT_OK(txn->Put("t", "1"));
  ASSERT_OK(txn->Commit());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, TransactionDBKindPrepClassicToLogIndex) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_EQ(RunCrashChild(dbname_, "TransactionDBKindPrepClassicToLogIndex"), 0);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  int prep = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open::KindPrep:AfterOpenBeforeFlush",
      [&prep](void*) { prep++; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TransactionDB::Open(log_index, txn_opts, dbname_, &txn_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(prep, 1);
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "t", &v));
  ASSERT_EQ(v, "1");
  delete txn_db;
}

TEST_F(CrashChild, DISABLED_TransactionDBKindPrepPreparedNotSupported) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, TransactionDBKindPrepPreparedNotSupported) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_EQ(RunCrashChild(dbname_, "TransactionDBKindPrepPreparedNotSupported"), 0);
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_TRUE(TransactionDB::Open(log_index, txn_opts, dbname_, &txn_db)
                  .IsNotSupported());
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Rollback());
  delete prepared[0];
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, TransactionDBPreparedCloseThenSwitchKind) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  delete txn;
  delete txn_db;  // default avoid_flush_during_shutdown=false: Close converts
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  ASSERT_TRUE(TransactionDB::Open(log_index, txn_opts, dbname_, &txn_db)
                  .IsNotSupported());
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Rollback());
  delete prepared[0];
  delete txn_db;
}

TEST_F(CrashChild, DISABLED_TransactionDBPreparedTwoWriteQueues) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  options.avoid_flush_during_shutdown = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "k", "v"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  if (arg_ == "pending") {
    PublishedSeqOnDisk before;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &before));
    // The normal write has reached WAL, but has not entered the MemTable.
    SyncPoint::GetInstance()->SetCallBack("MemTable::Add:Encoded", [&](void*) {
      ASSERT_OK(txn->Prepare());
      PublishedSeqOnDisk after;
      ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
      ASSERT_EQ(after.pubseq, before.pubseq);
      ASSERT_EQ(after.wal_number, before.wal_number);
      ASSERT_EQ(after.wal_offset, before.wal_offset);
      ::_exit(0);
    });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wo;
    wo.protection_bytes_per_key = 8;  // Enables MemTable::Add:Encoded.
    ASSERT_OK(txn_db->Put(wo, "pending", "v"));
    FAIL() << "MemTable::Add:Encoded did not exit";
  }
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

// Recover Prepare both before the published cursor and behind a pending
// normal write. Only covered MemTable data may be skipped, not the transaction.
TEST_F(DBCsppCrashSafeTest, TransactionDBPreparedTwoWriteQueues) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  options.avoid_flush_during_shutdown = true;
  // 2PC recovery flushes the WAL tail, which needs an ordinary table builder.
  SidePluginRepo repo;
  repo.Put("default", Options().table_factory);
  repo.Put("converted", options.table_factory);
  options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
      "Dispatch", {{"default", "$default"}}, repo);
  DispatcherTableBackPatch(options.table_factory.get(), repo);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  for (const char* arg : {"", "pending"}) {
    SCOPED_TRACE(arg);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "TransactionDBPreparedTwoWriteQueues", arg), 0);
    TransactionDB* txn_db = nullptr;
    bool converted = false;
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::AfterConvertBeforeAddFile",
        [&](void*) { converted = true; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(converted);
    ASSERT_EQ(CountL0(txn_db), *arg ? 2 : 1);  // Converted seed, plus WAL tail if pending.
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "k", &v));
    ASSERT_EQ(v, "v");
    if (*arg) {
      ASSERT_OK(txn_db->Get(ReadOptions(), "pending", &v));
      ASSERT_EQ(v, "v");
    }
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    ASSERT_EQ(prepared[0]->GetName(), "xid1");
    ASSERT_OK(prepared[0]->Commit());
    ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
    ASSERT_EQ(v, "v");
    delete prepared[0];
    delete txn_db;
  }
}

TEST_F(CrashChild, DISABLED_TwoWriteQueuesConcurrentPreparedRecovery) {
  constexpr int kWriters = 4;
  constexpr int kGroups = 3;
  constexpr int kPreparedPerGroup = 3;
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  options.two_write_queues = true;
  options.allow_concurrent_memtable_write = true;
  options.avoid_flush_during_shutdown = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  const std::string value(128, 'v');
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", value));
  TransactionOptions to;
  to.skip_prepare = false;
  auto prepare = [&](int id) {
    Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
    EXPECT_OK(txn->SetName("xid" + std::to_string(id)));
    EXPECT_OK(txn->Put("prep" + std::to_string(id), value));
    EXPECT_OK(txn->Prepare());
  };
  for (int id = 0; id < kPreparedPerGroup; id++) prepare(id);
  for (int group = 0; group < kGroups; group++) {
    PublishedSeqOnDisk before;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &before));
    std::mutex mutex;
    std::condition_variable cv;
    int queued = 0;
    int encoded = 0;
    bool resume = false;
    SyncPoint::GetInstance()->SetCallBack("WriteThread::JoinBatchGroup:Wait", [&](void* p) {
      auto* writer = static_cast<WriteThread::Writer*>(p);
      if (writer->disable_memtable) return;
      std::unique_lock<std::mutex> lock(mutex);
      queued++;
      cv.notify_all();
      if (writer->state == WriteThread::STATE_GROUP_LEADER) {
        cv.wait(lock, [&] { return queued == kWriters; });
      }
    });
    SyncPoint::GetInstance()->SetCallBack(
        "WriteThread::EnterAsBatchGroupLeader:End", [&](void* p) {
          auto* writer = static_cast<WriteThread::Writer*>(p);
          if (!writer->disable_memtable) {
            EXPECT_EQ(writer->write_group->size, kWriters);
          }
        });
    SyncPoint::GetInstance()->SetCallBack("MemTable::Add:Encoded", [&](void*) {
      std::unique_lock<std::mutex> lock(mutex);
      encoded++;
      cv.notify_all();
      cv.wait(lock, [&] { return resume; });
    });
    SyncPoint::GetInstance()->EnableProcessing();
    std::vector<std::thread> writers;
    for (int writer = 0; writer < kWriters; writer++) {
      const int id = group * kWriters + writer;
      writers.emplace_back([&, id] {
        WriteOptions wo;
        wo.protection_bytes_per_key = 8;
        EXPECT_OK(txn_db->Put(wo, "normal" + std::to_string(id), value));
      });
    }
    {
      std::unique_lock<std::mutex> lock(mutex);
      cv.wait(lock, [&] { return encoded == kWriters; });
    }
    for (int txn = 0; txn < kPreparedPerGroup; txn++) {
      prepare((group + 1) * kPreparedPerGroup + txn);
    }
    PublishedSeqOnDisk paused;
    EXPECT_TRUE(ReadPublishedSeqFile(dbname_, &paused));
    EXPECT_EQ(paused.pubseq, before.pubseq);
    EXPECT_EQ(paused.wal_number, before.wal_number);
    EXPECT_EQ(paused.wal_offset, before.wal_offset);
    {
      std::lock_guard<std::mutex> lock(mutex);
      resume = true;
      cv.notify_all();
    }
    for (auto& writer : writers) writer.join();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    PublishedSeqOnDisk after;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
    EXPECT_EQ(after.pubseq, before.pubseq + kWriters);
  }
  // Advance pubseq beyond the last deferred Prepare before consuming its stage.
  EXPECT_OK(txn_db->Put(WriteOptions(), "normal" + std::to_string(kGroups * kWriters), value));
  prepare((kGroups + 1) * kPreparedPerGroup);
  LogFlush(txn_db->GetDBOptions().info_log);
  std::string log;
  ASSERT_OK(ReadFileToString(Env::Default(), dbname_ + "/LOG", &log));
  EXPECT_EQ(log.find("PersistPublishedSequence seq "), std::string::npos);
  ::_exit(HasFailure() ? 1 : 0);
}

TEST_F(DBCsppCrashSafeTest, TwoWriteQueuesConcurrentPreparedRecovery) {
  Close();
  constexpr int kNormalWrites = 13;
  constexpr int kPrepared = 13;
  const std::string value(128, 'v');
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    options.two_write_queues = true;
    options.avoid_flush_during_shutdown = true;
    SidePluginRepo repo;
    repo.Put("default", Options().table_factory);
    repo.Put("converted", options.table_factory);
    options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
        "Dispatch", {{"default", "$default"}}, repo);
    DispatcherTableBackPatch(options.table_factory.get(), repo);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "TwoWriteQueuesConcurrentPreparedRecovery",
                           log_index ? "log-index" : "physical"), 0);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    TransactionDB* txn_db = nullptr;
    bool converted = false;
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::AfterConvertBeforeAddFile",
        [&](void*) { converted = true; });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status opened = TransactionDB::Open(options, txn_opts, dbname_, &txn_db);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(opened);
    ASSERT_TRUE(converted);
    std::string actual;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &actual));
    ASSERT_EQ(actual, value);
    for (int id = 0; id < kNormalWrites; id++) {
      ASSERT_OK(txn_db->Get(ReadOptions(), "normal" + std::to_string(id), &actual));
      ASSERT_EQ(actual, value);
    }
    for (int id = 0; id < kPrepared; id++) {
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep" + std::to_string(id), &actual).IsNotFound());
    }
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), kPrepared);
    std::set<std::string> names;
    for (auto* txn : prepared) names.insert(txn->GetName());
    for (int id = 0; id < kPrepared; id++) {
      ASSERT_EQ(names.count("xid" + std::to_string(id)), 1U);
    }
    for (auto* txn : prepared) {
      const int id = std::stoi(txn->GetName().substr(3));
      ASSERT_OK(id % 2 == 0 ? txn->Commit() : txn->Rollback());
      delete txn;
    }
    delete txn_db;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    prepared.clear();
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_TRUE(prepared.empty());
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &actual));
    ASSERT_EQ(actual, value);
    for (int id = 0; id < kNormalWrites; id++) {
      ASSERT_OK(txn_db->Get(ReadOptions(), "normal" + std::to_string(id), &actual));
      ASSERT_EQ(actual, value);
    }
    for (int id = 0; id < kPrepared; id++) {
      const Status status = txn_db->Get(ReadOptions(), "prep" + std::to_string(id), &actual);
      if (id % 2 == 0) {
        ASSERT_OK(status);
        ASSERT_EQ(actual, value);
      } else {
        ASSERT_TRUE(status.IsNotFound());
      }
    }
    delete txn_db;
  }
}

TEST_F(CrashChild, DISABLED_TransactionDBRollbackCloseThenSwitchKind) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, TransactionDBRollbackCloseThenSwitchKind) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "k", "v"));
  delete txn_db;
  ASSERT_EQ(RunCrashChild(dbname_, "TransactionDBRollbackCloseThenSwitchKind"), 0);
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Rollback());
  delete prepared[0];
  delete txn_db;  // default avoid_flush_during_shutdown=false: Close converts
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  ASSERT_OK(TransactionDB::Open(log_index, txn_opts, dbname_, &txn_db));
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "k", &v));
  ASSERT_EQ(v, "v");
  ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, KindPrepConvertFailFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.avoid_flush_during_shutdown = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  Options log_index = BaseCrashSafeOptions(dbname_, true, true);
  log_index.avoid_flush_during_shutdown = true;
  ASSERT_FALSE(log_index.check_wal_format);
  ASSERT_OK(TryReopen(log_index));
  ASSERT_EQ(Get("k"), "v");
  Close();
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::ConvertToSST:InjectStatus", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("inject convert");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TryReopen(log_index));
  ASSERT_EQ(Get("k"), "v");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}
#endif

TEST_F(DBCsppCrashSafeTest, DontConvertUsesWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, false, false);
  SetupCspp(&options, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, BestEffortsRecoveryFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.best_efforts_recovery = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, LogIndexOnRecoverOffUsesWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, false, true);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  Close();
  ASSERT_TRUE(env_->FileExists(CrashSafePubSeqFileName(dbname_)).IsNotFound());
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
}

TEST_F(DBCsppCrashSafeTest, ManifestRegistryIgnoresUnregisteredFiles) {
  for (bool osl : {false, true}) {
    SCOPED_TRACE(osl ? "OSL" : "CSPP");
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, false);
    if (osl) {
      SetupOsl(&options, true);
    }
    Destroy(options);
    ASSERT_OK(env_->CreateDirIfMissing(dbname_));
    const std::string high = MakeTableFileName(dbname_, 100);
    const std::string low = MakeTableFileName(dbname_, 10);
    ASSERT_OK(WriteStringToFile(env_, "", high));
    ASSERT_OK(WriteStringToFile(env_, "", low));
    ASSERT_TRUE(ListLeftovers(options, dbname_).empty());
    // Remove both so collision checks cannot hide a stale counter.
    ASSERT_OK(env_->DeleteFile(high));
    ASSERT_OK(env_->DeleteFile(low));
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
    for (const auto& path : ListLeftovers(options, dbname_))
      ASSERT_OK(env_->FileExists(path));
    Close();
    const auto before = ListLeftovers(options, dbname_);
    // The manifest remains authoritative when unrelated files appear.
    ASSERT_OK(WriteStringToFile(env_, "", low));
    ASSERT_EQ(ListLeftovers(options, dbname_), before);
    ASSERT_OK(env_->DeleteFile(low));
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
    for (const auto& path : ListLeftovers(options, dbname_))
      ASSERT_OK(env_->FileExists(path));
    Close();
    Destroy(options);
  }
}

TEST_F(DBCsppCrashSafeTest, CreateMemTableRepDoesNotOverwriteLeftover) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("keep", "me"));
  auto first = ListLeftovers(options, dbname_);
  ASSERT_EQ(first.size(), 2U);
  auto* cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto active = MakeTableFileName(dbname_, cfd->mem()->GetFileNumber());
  ASSERT_EQ(std::count(first.begin(), first.end(), active), 1);
  std::string before;
  ASSERT_OK(ReadFileToString(env_, active, &before));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("other", "x"));
  auto after_list = ListLeftovers(options, dbname_);
  ASSERT_EQ(after_list, first);
  ASSERT_NE(MakeTableFileName(dbname_, cfd->mem()->GetFileNumber()), active);
  std::string after;
  ASSERT_OK(ReadFileToString(env_, active, &after));
  ASSERT_EQ(before, after);
}

TEST_F(DBCsppCrashSafeTest, Allow2pcAloneStillConverts) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.allow_2pc = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("k", "v"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  Close();
  ASSERT_EQ(ListLeftovers(options, dbname_).size(), 2U);
  for (const auto& path : ListLeftovers(options, dbname_))
    ASSERT_OK(env_->FileExists(path));
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k"), "v");
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_WalFilterFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_[1] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "a", std::string(128, 'a')));
  ASSERT_OK(child_db->Put(WriteOptions(), "b", std::string(128, 'b')));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WalFilterFallsBackToWal) {
  class IgnoreRecords final : public WalFilter {
   public:
    int calls = 0;
    const char* Name() const override { return "IgnoreRecords"; }
    WalProcessingOption LogRecordFound(unsigned long long, const std::string&,
                                       const WriteBatch&, WriteBatch*,
                                       bool*) override {
      ++calls;
      return WalProcessingOption::kIgnoreCurrentRecord;
    }
  };
  for (bool osl : {false, true}) {
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(log_index);
      Close();
      Options options = BaseCrashSafeOptions(dbname_, true, log_index);
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      ASSERT_EQ(RunCrashChild(dbname_, "WalFilterFallsBackToWal",
                              std::string(osl ? "1" : "0") +
                                  (log_index ? "1" : "0")), 0);
      ASSERT_FALSE(ListLeftovers(options, dbname_).empty());
      IgnoreRecords filter;
      options.wal_filter = &filter;
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(filter.calls, 2);
      ASSERT_EQ(Get("a"), "NOT_FOUND");
      ASSERT_EQ(Get("b"), "NOT_FOUND");
      ASSERT_EQ(CountL0(db_), 0);
      Close();
    }
  }
}

TEST_F(CrashChild, DISABLED_LeftoverNoMagicFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "bad", "hdr"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, LeftoverNoMagicFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  for (const std::string damage : {"empty", "short-header", "missing-magic"}) {
    SCOPED_TRACE(damage);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "LeftoverNoMagicFallsBackToWal"), 1);
    auto leftovers = ListLeftovers(options, dbname_);
    ASSERT_FALSE(leftovers.empty());
    const int fd = ::open(leftovers[0].c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    terark::DFA_MmapHeader hdr{};
    if (damage == "missing-magic") {
      ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
                static_cast<ssize_t>(sizeof(hdr)));
      std::memset(hdr.reserved, 0, sizeof(hdr.reserved));
      ASSERT_EQ(::pwrite(fd, &hdr, sizeof(hdr), 0),
                static_cast<ssize_t>(sizeof(hdr)));
    } else {
      ASSERT_EQ(::ftruncate(fd, damage == "empty" ? 0 : sizeof(hdr) - 1), 0);
    }
    ::close(fd);
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("bad"), "hdr");
    Close();
  }
}

TEST_F(CrashChild, DISABLED_DualLeftoverSecondConvertFails) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "a", "1"));
  ASSERT_OK(static_cast<DBImpl*>(child_db)->TEST_SwitchMemtable());
  ASSERT_OK(child_db->Put(WriteOptions(), "b", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, DualLeftoverSecondConvertFails) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "DualLeftoverSecondConvertFails"), 1);
  SyncPoint::GetInstance()->EnableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::atomic<int> converts{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::ConvertToSST:InjectStatus", [&converts](void* arg) {
        if (converts.fetch_add(1) >= 1) {
          *static_cast<Status*>(arg) = Status::IOError("second leftover");
        }
      });
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(CrashChild, DISABLED_TruncateInjectFailureFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "tr", "ok"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, TruncateInjectFailureFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "TruncateInjectFailureFallsBackToWal"), 1);
  SyncPoint::GetInstance()->EnableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  bool truncate_called = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTableRep::ConvertToSST:Truncate", [&truncate_called](void* arg) {
        truncate_called = true;
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("inject truncate");
      });
  ASSERT_OK(TryReopen(options));
  ASSERT_TRUE(truncate_called);
  ASSERT_EQ(Get("tr"), "ok");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(CrashChild, DISABLED_AfterConvertBeforeAddFileKeepsRegisteredFile) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, true, arg_[1] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  auto* cfd = static_cast<DBImpl*>(child_db)->GetVersionSet()
                  ->GetColumnFamilySet()->GetDefault();
  ASSERT_OK(WriteStringToFile(
      options.env, MakeTableFileName(dbname_, cfd->mem()->GetFileNumber()),
      dbname_ + "/active-file"));
  ASSERT_OK(child_db->Put(WriteOptions(), "or", std::string(128, 'v')));
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_AfterConvertBeforeAddFileKeepsRegisteredFileRecover) {
  ASSERT_EQ(arg_.size(), 3U);
  Options options = BaseCrashSafeOptions(dbname_, true, arg_[1] == '1');
  if (arg_[0] == '1') SetupOsl(&options, true);
  const char* points[] = {
      "MemTableRep::ConvertToSST:Truncate",
      "CrashSafeRecover::AfterConvertBeforeAddFile",
      "CrashSafeRecover::AfterConvertBeforeAddFile",
      "DBImpl::RegisterMemTableFile:AfterLogAndApply"};
  ASSERT_LT(arg_[2] - '0', 4);
  SyncPoint::GetInstance()->SetCallBack(
      points[arg_[2] - '0'],
      [&](void*) {
        if (arg_[2] == '1') {
          // Model an incomplete SST tail, without claiming this callback runs
          // in the middle of a write. The persisted trie remains intact.
          const auto files = ListLeftovers(options, dbname_);
          ASSERT_EQ(files.size(), 2U);
          std::string active;
          ASSERT_OK(ReadFileToString(options.env, dbname_ + "/active-file", &active));
          ASSERT_EQ(std::count(files.begin(), files.end(), active), 1);
          const int fd = ::open(active.c_str(), O_RDWR);
          ASSERT_GE(fd, 0);
          uint64_t structure_size = 0;
          if (arg_[0] == '1') {
            terark::OSL_MmapHeader hdr{};
            ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
                      static_cast<ssize_t>(sizeof(hdr)));
            structure_size = hdr.mem_used;
          } else {
            terark::DFA_MmapHeader hdr{};
            ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
                      static_cast<ssize_t>(sizeof(hdr)));
            structure_size = hdr.file_size;
          }
          uint64_t size = 0;
          ASSERT_OK(options.env->GetFileSize(active, &size));
          ASSERT_GT(size, structure_size);
          ASSERT_EQ(::ftruncate(fd, size - 1), 0);
          ::close(fd);
        }
        ::_exit(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* recover_db = nullptr;
  DB::Open(options, dbname_, &recover_db);
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AfterConvertBeforeAddFileKeepsRegisteredFile) {
  Close();
  for (bool osl : {false, true}) {
    for (bool log_index : {false, true}) {
      for (int window = 0; window < 4; ++window) {
        const std::string config = std::to_string(osl) +
            std::to_string(log_index) + std::to_string(window);
        SCOPED_TRACE(config);
        Options options = BaseCrashSafeOptions(dbname_, true, log_index);
        if (osl) SetupOsl(&options, true);
        Destroy(options);
        ASSERT_EQ(RunCrashChild(dbname_,
            "AfterConvertBeforeAddFileKeepsRegisteredFile", config), 1);
        const auto before = ListLeftovers(options, dbname_);
        ASSERT_EQ(before.size(), 2U);
        std::string active;
        ASSERT_OK(ReadFileToString(env_, dbname_ + "/active-file", &active));
        ASSERT_EQ(std::count(before.begin(), before.end(), active), 1);
        for (const auto& path : before) ASSERT_OK(env_->FileExists(path));
        // Before commit, interrupt the same file twice to exercise footer
        // replacement, not just a one-time conversion of the original source.
        for (int crash = 0; crash < (window == 3 ? 1 : 2); ++crash) {
          ASSERT_EQ(RunCrashChild(dbname_,
              "AfterConvertBeforeAddFileKeepsRegisteredFileRecover", config), 1);
          ASSERT_OK(env_->FileExists(active));
          if (window != 3) {
            ASSERT_EQ(ListLeftovers(options, dbname_), before);
            for (const auto& path : before) ASSERT_OK(env_->FileExists(path));
          }
          PublishedSeqOnDisk rec;
          ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
          ASSERT_EQ(rec.generation & 1, 0U);
        }
        int converted = 0;
        SyncPoint::GetInstance()->SetCallBack(
            "MemTableRep::ConvertToSST:After", [&](void*) { ++converted; });
        SyncPoint::GetInstance()->EnableProcessing();
        ASSERT_OK(TryReopen(options));
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_EQ(converted, window == 3 ? 0 : 1);
        ASSERT_EQ(Get("or"), std::string(128, 'v'));
        std::vector<LiveFileMetaData> files;
        db_->GetLiveFilesMetaData(&files);
        ASSERT_EQ(files.size(), 1U);
        ASSERT_EQ(files.front().level, 0);
        ASSERT_EQ(MakeTableFileName(dbname_, files.front().file_number),
                  active);
        Close();
        ASSERT_OK(TryReopen(options));
        ASSERT_EQ(Get("or"), std::string(128, 'v'));
        ASSERT_EQ(CountL0(db_), 1);
        Close();
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, CrashSafeOrLogIndexDisablesWalCompression) {
  for (bool crash_safe : {false, true}) {
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(crash_safe);
      SCOPED_TRACE(log_index);
      Close();
      Options options = BaseCrashSafeOptions(dbname_, crash_safe, log_index);
      options.wal_compression = kZSTD;
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      ASSERT_EQ(db_->GetDBOptions().wal_compression,
                crash_safe || log_index ? kNoCompression : kZSTD);
      ASSERT_OK(Put("k", "v"));
      Reopen(options);
      ASSERT_EQ(Get("k"), "v");
    }
  }
}

TEST_F(CrashChild, DISABLED_AfterWriteToWALGhostCopyHidden) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterWriteToWALBeforePublish",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Put(WriteOptions(), "tail", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AfterWriteToWALGhostCopyHidden) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  {
    ASSERT_OK(TryReopen(options));
    ASSERT_OK(Put("first", "1"));
    Close();
  }
  ASSERT_EQ(RunCrashChild(dbname_, "AfterWriteToWALGhostCopyHidden"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("first"), "1");
  ASSERT_EQ(Get("tail"), "2");
  ASSERT_OK(Put("bump", "seq"));
  ASSERT_EQ(Get("tail"), "2");
  int n = 0;
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
  for (it->Seek("tail"); it->Valid() && it->key() == "tail"; it->Next()) {
    n++;
  }
  ASSERT_OK(it->status());
  ASSERT_EQ(n, 1);
}

TEST_F(CrashChild, DISABLED_WriteCommittedPrepareInDoubt) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid1"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareInDoubt) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPrepareInDoubt"), 1);
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Rollback());
  delete prepared[0];
  delete txn_db;
}

TEST_F(CrashChild, DISABLED_WriteCommittedPrepareAndCommit) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  std::atomic<bool> prepare_done{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&prepare_done](void*) {
        if (prepare_done.load(std::memory_order_acquire)) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xid2"));
  ASSERT_OK(txn->Put("pc", "v"));
  ASSERT_OK(txn->Prepare());
  prepare_done.store(true, std::memory_order_release);
  ASSERT_OK(txn->Commit());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareAndCommit) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPrepareAndCommit"), 1);
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_TRUE(prepared.empty());
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "pc", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareTwoQueuesPublishes) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xidq"));
  ASSERT_OK(txn->Put("pq", "1"));
  ASSERT_OK(txn->Prepare());
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.wal_number, 0U);
  // The prepare is the first record of the first WAL (classic format), so its
  // record position is 0: that is where the published cursor stops.
  ASSERT_EQ(rec.wal_offset, 0U);
  ASSERT_OK(txn->Rollback());
  delete txn;
  delete txn_db;
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_WriteCommittedPrepareTwoQueuesInDoubt) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xidq1"));
  ASSERT_OK(txn->Put("prepq", "v"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareTwoQueuesInDoubt) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPrepareTwoQueuesInDoubt"), 1);
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Rollback());
  delete prepared[0];
  delete txn_db;
}

TEST_F(CrashChild, DISABLED_WriteCommittedPrepareTwoQueuesAndCommit) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  std::atomic<bool> prepare_done{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&prepare_done](void*) {
        if (prepare_done.load(std::memory_order_acquire)) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("xidq2"));
  ASSERT_OK(txn->Put("pcq", "v"));
  ASSERT_OK(txn->Prepare());
  prepare_done.store(true, std::memory_order_release);
  ASSERT_OK(txn->Commit());
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareTwoQueuesAndCommit) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.two_write_queues = true;
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPrepareTwoQueuesAndCommit"), 1);
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_TRUE(prepared.empty());
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "pcq", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
}
#endif

// WriteCommitted prepares registered by DoWriteWAL clamp the published WAL
// cursor. Everything below checks that clamp and its recovery behaviour.
TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareRegistersPendingPosition) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));

  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());

  // The published cursor stops at the prepare record, which is exactly the
  // position reported by the tracker.
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  uint64_t pending_off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&pending_off), rec.wal_number);
  ASSERT_EQ(pending_off, rec.wal_offset);
  ASSERT_GT(pending_off, 0U);
  ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 1U);

  // Committing publishes the end of the commit record.
  ASSERT_OK(txn->Commit());
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&pending_off), 0U);
  ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 0U);
  PublishedSeqOnDisk after;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
  ASSERT_EQ(after.wal_number, rec.wal_number);
  ASSERT_GT(after.wal_offset, rec.wal_offset);
  LogsWithPrepTracker* tracker = impl->logs_with_prep_tracker();
  ASSERT_EQ(tracker->FindMinLogContainingOutstandingPrep(), 0U);
  ASSERT_EQ(tracker->TEST_LogsWithPrepSize(), 0U);
  delete txn;
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedRollbackResolvesCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  PublishedSeqOnDisk pinned;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
  ASSERT_EQ(impl->TEST_OutstandingPrep(pinned.wal_number), 1U);

  // The rollback marker write carries log_ref, so it resolves the prepare and
  // publishes its own end position.
  ASSERT_OK(txn->Rollback());
  ASSERT_EQ(impl->TEST_FindMinPendingPos(nullptr), 0U);
  ASSERT_EQ(impl->TEST_OutstandingPrep(pinned.wal_number), 0U);
  PublishedSeqOnDisk after;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
  ASSERT_EQ(after.wal_number, pinned.wal_number);
  ASSERT_GT(after.wal_offset, pinned.wal_offset);
  delete txn;
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedUnresolvedPreparePinsCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* t1 = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(t1->SetName("t1"));
  ASSERT_OK(t1->Put("k1", "v"));
  ASSERT_OK(t1->Prepare());
  Transaction* t2 = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(t2->SetName("t2"));
  ASSERT_OK(t2->Put("k2", "v"));
  ASSERT_OK(t2->Prepare());

  PublishedSeqOnDisk pinned;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
  uint64_t off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), pinned.wal_number);
  ASSERT_EQ(off, pinned.wal_offset);

  // The commit resolves one of the two prepares of this log, so the log still
  // pins the cursor and the published position must not move.
  ASSERT_OK(t1->Commit());
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), pinned.wal_number);
  ASSERT_EQ(off, pinned.wal_offset);
  PublishedSeqOnDisk mid;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &mid));
  ASSERT_EQ(mid.wal_number, pinned.wal_number);
  ASSERT_EQ(mid.wal_offset, pinned.wal_offset);

  // With the second prepare resolved the cursor advances at once.
  ASSERT_OK(t2->Commit());
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), 0U);
  PublishedSeqOnDisk tail;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &tail));
  ASSERT_EQ(tail.wal_number, pinned.wal_number);
  ASSERT_GT(tail.wal_offset, pinned.wal_offset);
  delete t1;
  delete t2;
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareInNewWalPinsCursor) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* t1 = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(t1->SetName("t1"));
  ASSERT_OK(t1->Put("k1", "v"));
  ASSERT_OK(t1->Prepare());
  ASSERT_OK(impl->TEST_SwitchWAL());
  Transaction* t2 = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(t2->SetName("t2"));
  ASSERT_OK(t2->Put("k2", "v"));
  ASSERT_OK(t2->Prepare());

  // Both prepares are pending: the cursor is pinned by the one in the first
  // log, even though the second log is the current one.
  PublishedSeqOnDisk pinned;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
  uint64_t off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), pinned.wal_number);
  ASSERT_EQ(off, pinned.wal_offset);

  // Committing t1 resolves only its own log. The prepare of t2, in the next
  // log, takes over as the pin, and the cursor is published in that log at
  // t2's prepare position, not at the end of the commit record.
  ASSERT_OK(t1->Commit());
  const uint64_t t2_log = impl->TEST_FindMinPendingPos(&off);
  ASSERT_GT(t2_log, pinned.wal_number);
  PublishedSeqOnDisk mid;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &mid));
  ASSERT_EQ(mid.wal_number, t2_log);
  ASSERT_EQ(mid.wal_offset, off);

  ASSERT_OK(t2->Commit());
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), 0U);
  PublishedSeqOnDisk tail;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &tail));
  ASSERT_EQ(tail.wal_number, t2_log);
  ASSERT_GT(tail.wal_offset, mid.wal_offset);
  delete t1;
  delete t2;
  delete txn_db;
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedLogIndexPrepareAtFileStart) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("first"));
  ASSERT_OK(txn->Put("k", "v"));
  ASSERT_OK(txn->Prepare());

  // The prepare is the first record after the raw log prefix. In the
  // log-index coordinate a record position is the end of its raw header,
  // which is legal and must not be mistaken for "no position".
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(rec.wal_offset, log::kRawLogPrefixSize + sizeof(log::RawRecHeader));
  uint64_t off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), rec.wal_number);
  ASSERT_EQ(off, log::kRawLogPrefixSize + sizeof(log::RawRecHeader));
  ASSERT_OK(txn->Rollback());
  delete txn;
  delete txn_db;
}

#if !defined(OS_WIN)
TEST_F(CrashChild, DISABLED_WriteCommittedPendingPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  // The write after the prepare is published, but the cursor stays at the
  // prepare record.
  ASSERT_GT(rec.wal_offset, 0U);
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_WriteCommittedSecondCrashKeepsPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  PublishedSeqOnDisk before;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &before));
  ASSERT_GT(before.wal_offset, 0U);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  // Recovery re-seeds the pending position from the recovered prepare.
  uint64_t off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), before.wal_number);
  ASSERT_EQ(off, before.wal_offset);
  ASSERT_OK(txn_db->Put(WriteOptions(), "after2", "3"));
  // The new write cannot publish past the still pending prepare.
  PublishedSeqOnDisk after;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &after));
  ASSERT_EQ(after.wal_number, before.wal_number);
  ASSERT_EQ(after.wal_offset, before.wal_offset);
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_WriteCommittedMergeAfterPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "m", "a"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Merge(WriteOptions(), "m", "x"));
  ASSERT_OK(txn_db->Merge(WriteOptions(), "m", "y"));
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "m", &v));
  ASSERT_EQ(v, "a,x,y");
  ::_exit(0);
}

// An unresolved WritePrepared transaction pins the published cursor to its
// prepare record; the Put after it is published but cannot move the cursor.
TEST_F(CrashChild, DISABLED_WritePreparedPendingPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
  ::_exit(0);
}

// The pending prepare lands in the second WAL: every log before the cursor
// log is skipped as a whole, and replay starts inside the cursor log.
TEST_F(CrashChild, DISABLED_WritePreparedPendingPrepareInNewWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_OK(impl->TEST_SwitchWAL());
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
  ::_exit(0);
}

// The threshold is checked before appending, so each Put flushes the batch of
// the previous one: two unprepared batches, then the prepare marker carrying
// the last one. Replay of the unresolved transaction must start at the first
// unprepared batch.
TEST_F(CrashChild, DISABLED_WriteUnpreparedPendingPrepare) {
  Options options = BaseCrashSafeOptions(
      dbname_, true, arg_.find("log_index") != std::string::npos);
  options.two_write_queues = arg_.find("two_queues") != std::string::npos;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  to.write_batch_flush_threshold = 1;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("wup"));
  ASSERT_OK(txn->Put("k1", "v1"));
  ASSERT_OK(txn->Put("k2", "v2"));
  ASSERT_OK(txn->Put("k3", "v3"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

// The same batching, but the WAL is switched in the middle: k1 is flushed
// before the switch, k2 and the prepare marker after it. The transaction
// therefore has batches in two WALs.
TEST_F(CrashChild, DISABLED_WriteUnpreparedPendingPrepareAcrossWals) {
  Options options = BaseCrashSafeOptions(
      dbname_, true, arg_.find("log_index") != std::string::npos);
  options.two_write_queues = arg_.find("two_queues") != std::string::npos;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  TransactionOptions to;
  to.skip_prepare = false;
  to.write_batch_flush_threshold = 1;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("wup"));
  ASSERT_OK(txn->Put("k1", "v1"));
  // This Put flushes k1 to the WAL that is current now.
  ASSERT_OK(txn->Put("k2", "v2"));
  ASSERT_OK(impl->TEST_SwitchWAL());
  // This one flushes k2 to the new WAL; Prepare flushes k3 with the markers.
  ASSERT_OK(txn->Put("k3", "v3"));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

// Same batching, but the transaction never reaches Prepare: recovery must
// roll back every replayed batch. The last Put is still buffered and never
// reaches the WAL.
TEST_F(CrashChild, DISABLED_WriteUnpreparedUnpreparedOnly) {
  Options options = BaseCrashSafeOptions(
      dbname_, true, arg_.find("log_index") != std::string::npos);
  options.two_write_queues = arg_.find("two_queues") != std::string::npos;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  to.write_batch_flush_threshold = 1;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("wup"));
  ASSERT_OK(txn->Put("k1", "v1"));
  ASSERT_OK(txn->Put("k2", "v2"));
  ASSERT_OK(txn->Put("k3", "v3"));
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_WriteUnpreparedSkipPrepareCommit) {
  Options options = BaseCrashSafeOptions(
      dbname_, true, arg_.find("log_index") != std::string::npos);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.write_batch_flush_threshold = 1;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("wup"));
  ASSERT_OK(txn->Put("k1", "v1"));
  ASSERT_OK(txn->Put("k2", "v2"));
  const std::thread::id main_thread = std::this_thread::get_id();
  std::atomic<int> writes{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:BeforeLeaderEnters", [&](void*) {
        if (std::this_thread::get_id() != main_thread) {
          return;
        }
        if (++writes == 2) {
          // The prepared batch is in the WAL; the commit marker is not.
          ::_exit(0);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = txn->Commit();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fprintf(stderr, "Commit returned without a crash: %s\n",
          s.ToString().c_str());
  ::_exit(1);
}

TEST_F(CrashChild, DISABLED_FastRecoveryWithoutPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(child_db->Put(WriteOptions(), "k" + std::to_string(i), "v"));
  }
  ::_exit(0);
}

// Same WAL content as FastRecoveryWithoutPrepare, but opened as a
// WriteCommitted TransactionDB (allow_2pc() == true), which is the path that
// the sequence based skip and the prepare position tracking apply to.
TEST_F(CrashChild, DISABLED_WriteCommittedFastRecovery) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(txn_db->Put(WriteOptions(), "k" + std::to_string(i), "v"));
  }
  ::_exit(0);
}

// The prepare is the first record of the log-index WAL, so its position is
// kRawLogPrefixSize + sizeof(log::RawRecHeader): a legal record position that
// must not be read as "no position" when the recovery seeks to it.
TEST_F(CrashChild, DISABLED_WriteCommittedLogIndexPendingPrepare) {
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("first"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
  ::_exit(0);
}

// A WAL record holding transaction A's commit followed by B's prepare is what
// makes MarkCommit's nested Iterate replace src_batch_ before MarkBeginPrepare
// reads it: the rebuilt prepare takes its WAL reference from src_batch_, which
// the commit left pointing at a batch that DeleteRecoveredTransaction has
// already freed. Group commit is what produces such a record: all of the
// group's batches go into one log record. C is prepared first and left
// pending, so the published cursor stays before A's prepare record and
// recovery replays that record.
TEST_F(CrashChild, DISABLED_WriteCommittedCommitBeforePrepareInOneRecord) {
  const bool with_ts = arg_ == "timestamp";
  Options options =
      BaseCrashSafeOptions(dbname_, !with_ts, arg_ == "log-index");
  if (with_ts) {
    // The CSpp memtable refuses a non-bytewise comparator. This case only
    // needs the merged [commit][prepare] record to be written and replayed,
    // which any factory does.
    options.memtable_factory = std::make_shared<SkipListFactory>();
    options.table_factory = Options().table_factory;
  }
  options.create_missing_column_families = with_ts;
  std::vector<ColumnFamilyDescriptor> cfs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName, options)};
  if (with_ts) {
    ColumnFamilyOptions ts_opts(options);
    ts_opts.comparator = test::BytewiseComparatorWithU64TsWrapper();
    cfs.emplace_back("tscf", ts_opts);
  }
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, cfs, &handles,
                                &txn_db));
  ColumnFamilyHandle* ts_cf = with_ts ? handles[1] : handles[0];
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
  TransactionOptions to;
  to.skip_prepare = false;
  auto begin = [&](const char* name) {
    Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
    EXPECT_OK(txn->SetName(name));
    return txn;
  };

  Transaction* c = begin("C");
  ASSERT_OK(c->Put("prepC", "v"));
  ASSERT_OK(c->Prepare());
  Transaction* a = begin("A");
  ASSERT_OK(a->Put(ts_cf, "a", "1"));
  ASSERT_OK(a->Prepare());
  Transaction* b = begin("B");
  ASSERT_OK(b->Put("b", "1"));

  std::mutex mutex;
  std::condition_variable cv;
  int queued = 0;
  bool commit_was_leader = false;
  SyncPoint::GetInstance()->SetCallBack(
      "WriteThread::JoinBatchGroup:Wait", [&](void* p) {
        auto* writer = static_cast<WriteThread::Writer*>(p);
        std::unique_lock<std::mutex> lock(mutex);
        if (writer->state == WriteThread::STATE_GROUP_LEADER && queued == 0) {
          commit_was_leader = true;
        }
        queued++;
        cv.notify_all();
        if (writer->state == WriteThread::STATE_GROUP_LEADER) {
          cv.wait(lock, [&] { return queued == 2; });
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "WriteThread::EnterAsBatchGroupLeader:End", [&](void* p) {
        auto* writer = static_cast<WriteThread::Writer*>(p);
        EXPECT_EQ(writer->write_group->size, 2U);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  if (with_ts) {
    ASSERT_OK(a->SetCommitTimestamp(100));
  }
  Status commit_status;
  std::thread committer([&] { commit_status = a->Commit(); });
  {
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait(lock, [&] { return queued >= 1; });
  }
  Status prepare_status;
  std::thread preparer([&] { prepare_status = b->Prepare(); });
  committer.join();
  preparer.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(commit_status);
  EXPECT_OK(prepare_status);
  EXPECT_TRUE(commit_was_leader);
  // C and B are still pending; the cursor cannot pass C's prepare record.
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  uint64_t off = 0;
  EXPECT_NE(impl->TEST_FindMinPendingPos(&off), 0U);
  EXPECT_GT(off, 0U);
  if (!with_ts) {
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    EXPECT_EQ(impl->TEST_FindMinPendingPos(&off), rec.wal_number);
    EXPECT_EQ(off, rec.wal_offset);
  }
  ::_exit(HasFailure() ? 1 : 0);
}

TEST_F(CrashChild, DISABLED_WriteCommittedFormatSeed) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "old", "1"));
  ::_exit(0);
}

// The prepare that stays pending is far enough into the second log that a
// coordinate conversion error cannot be hidden by a near-zero offset. The
// committed write makes the next incarnation's full replay leave data in its
// memtable, which recovery then flushes.
TEST_F(CrashChild, DISABLED_WriteCommittedLogIndexPendingPrepareInWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "s"));
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* rolled_back = txn_db->BeginTransaction(WriteOptions(), to);
  // The long name makes the rollback marker large, which pushes the prepare of
  // the second transaction far into the new log.
  ASSERT_OK(rolled_back->SetName(std::string(512, 'r')));
  ASSERT_OK(rolled_back->Put("oldkey", std::string(256, 'x')));
  ASSERT_OK(rolled_back->Prepare());
  ASSERT_OK(impl->TEST_SwitchWAL());
  ASSERT_OK(rolled_back->Rollback());
  delete rolled_back;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("pending"));
  ASSERT_OK(txn->Put("prep", "v"));
  ASSERT_OK(txn->Prepare());
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_GT(rec.wal_offset, 4 * sizeof(log::RawRecHeader));
  ::_exit(0);
}

// The sidecar was deleted, so this incarnation replays the log-index WAL under
// a classic option and keeps its pending prepare. The write after the prepare
// is clamped back into that old WAL, so the new sidecar carries the classic
// kind while the cursor points into a log-index file.
TEST_F(CrashChild, DISABLED_WriteCommittedReopenClassicKeepsPending) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(txn_db->Put(WriteOptions(), "after2", "3"));
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_LT(rec.wal_number, rec.kind_since_wal);
  ::_exit(0);
}

// Recovers the previous incarnation, whose only WAL is entirely covered by the
// cursor, then writes into the WAL this incarnation creates, leaving that older
// WAL behind.
TEST_F(CrashChild, DISABLED_WriteCommittedWalAfterRecovery) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  ASSERT_OK(txn_db->Put(WriteOptions(), "tail", "2"));
  ::_exit(0);
}

// Opens in the other WAL format, which makes Open convert the previous
// leftover and restart the WAL, then crashes after a write in the new format.
TEST_F(CrashChild, DISABLED_WriteCommittedAfterKindSwitch) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_ == "log-index");
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  int prep = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open::KindPrep:AfterOpenBeforeFlush",
      [&prep](void*) { ++prep; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(prep, 1);
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "old", &v));
  ASSERT_EQ(v, "1");
  ASSERT_OK(txn_db->Put(WriteOptions(), "new", "2"));
  ::_exit(0);
}
#endif

TEST_F(DBCsppCrashSafeTest, WriteCommittedPrepareSurvivesSecondCrash) {
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    const char* arg = log_index ? "log-index" : "";
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPendingPrepare", arg), 0);
    // The second incarnation recovers the prepare and crashes without
    // resolving it, so the cursor must stay pinned at the prepare record.
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedSecondCrashKeepsPrepare", arg), 0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_GT(rec.wal_offset, 0U);
    ASSERT_EQ(rec.wal_offset_kind, log_index ? 2U : 1U);

    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The seek starts at the prepare record, in the coordinate of the WAL
    // format that was actually written.
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    // prepare + after in the first WAL, after2 in the WAL the second
    // incarnation created after its recovery.
    ASSERT_EQ(replayed.load(), 3);
    auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
    uint64_t off = 0;
    ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), rec.wal_number);
    ASSERT_EQ(off, rec.wal_offset);
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "after", &v));
    ASSERT_EQ(v, "2");
    ASSERT_OK(txn_db->Get(ReadOptions(), "after2", &v));
    ASSERT_EQ(v, "3");
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    // The recovered transaction kept its data through two non-clean shutdowns.
    ASSERT_OK(prepared[0]->Commit());
    delete prepared[0];
    ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
    ASSERT_EQ(v, "v");
    delete txn_db;
  }
}

TEST_F(DBCsppCrashSafeTest, WriteCommittedMergeAfterPrepareNotReapplied) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Destroy(options);
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedMergeAfterPrepare"), 0);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.wal_offset, 0U);

  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  std::string v;
  // The merges are covered by the published sequence and already in the
  // leftover memtable. Replaying them would append their operands again,
  // giving "a,x,y,x,y".
  ASSERT_OK(txn_db->Get(ReadOptions(), "m", &v));
  ASSERT_EQ(v, "a,x,y");
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Commit());
  delete prepared[0];
  ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
}


// The WritePrepared prepare record is the seek target of recovery, so only
// the prepare marker and the Put after it are replayed. The prepare's data is
// skipped by sequence but still rebuilt into the recovered transaction.
TEST_F(DBCsppCrashSafeTest, WritePreparedRecoverySeeksToPendingPrepare) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
    ASSERT_EQ(RunCrashChild(dbname_, "WritePreparedPendingPrepare",
                            log_index ? "log-index" : ""),
              0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_GT(rec.wal_offset, 0U);
    ASSERT_EQ(rec.wal_offset_kind, log_index ? 2U : 1U);
    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The seek starts at the prepare record, in the coordinate of the WAL
    // format that was actually written.
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    // The prepare marker and the published Put after it; the seed Put is
    // behind the seek.
    ASSERT_EQ(replayed.load(), 2);
    auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
    uint64_t off = 0;
    ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), rec.wal_number);
    ASSERT_EQ(off, rec.wal_offset);
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "after", &v));
    ASSERT_EQ(v, "2");
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    ASSERT_EQ(prepared[0]->GetName(), "pending");
    // The skipped prepare data still made it into the recovered transaction.
    ASSERT_OK(prepared[0]->Commit());
    delete prepared[0];
    ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
    ASSERT_EQ(v, "v");
    delete txn_db;
  }
}

// A pending prepare in the second WAL makes recovery skip the logs before the
// cursor log as a whole and seek inside the cursor log.
TEST_F(DBCsppCrashSafeTest, WritePreparedSkipsLogsBeforePendingPrepare) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
    ASSERT_EQ(RunCrashChild(dbname_, "WritePreparedPendingPrepareInNewWal",
                            log_index ? "log-index" : ""),
              0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    // The prepare is the first record of the new WAL, so the cursor sits at
    // the very beginning of that log's records (after the raw log prefix).
    const uint64_t first_record = rec.wal_offset_kind == 2 ? log::kRawLogPrefixSize : 0;
    ASSERT_EQ(PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind), first_record);
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before",
        [&](void*) { ++seeks; });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The seed's log is skipped without reading any of its records: only the
    // prepare and the Put after it in the cursor log are replayed.
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(replayed.load(), 2);
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "after", &v));
    ASSERT_EQ(v, "2");
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    ASSERT_OK(prepared[0]->Commit());
    delete prepared[0];
    ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
    ASSERT_EQ(v, "v");
    delete txn_db;
  }
}

// WriteUnprepared recovery must start at the first unprepared batch: the
// recovered transaction then holds every batch, so committing it after
// recovery makes k1 visible too. A replay that started at the second batch or
// at the prepare marker could not do that.
TEST_F(DBCsppCrashSafeTest, WriteUnpreparedCrashRecovery) {
  Close();
  for (bool two_queues : {false, true}) {
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(two_queues);
      SCOPED_TRACE(log_index);
      Options options = BaseCrashSafeOptions(dbname_, true, log_index);
      options.two_write_queues = two_queues;
      Destroy(options);
      TransactionDBOptions txn_opts;
      txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
      std::string arg = two_queues ? "two_queues" : "one_queue";
      if (log_index) {
        arg += "_log_index";
      }
      ASSERT_EQ(RunCrashChild(dbname_, "WriteUnpreparedPendingPrepare", arg),
                0);
      PublishedSeqOnDisk rec;
      ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
      ASSERT_GT(rec.wal_offset, 0U);
      std::atomic<uint64_t> seek_off{0};
      std::atomic<int> seeks{0};
      SyncPoint::GetInstance()->SetCallBack(
          "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
            seek_off.store(*static_cast<uint64_t*>(p));
            ++seeks;
          });
      SyncPoint::GetInstance()->EnableProcessing();
      TransactionDB* txn_db = nullptr;
      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      if (two_queues) {
        // The leftover Convert is refused for seq_per_batch with two write
        // queues, so the whole WAL is replayed from the start.
        ASSERT_EQ(seeks.load(), 0);
      } else {
        ASSERT_EQ(seeks.load(), 1);
        ASSERT_EQ(seek_off.load(),
                  PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
      }
      std::string v;
      ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
      ASSERT_EQ(v, "1");
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k1", &v).IsNotFound());
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k2", &v).IsNotFound());
      std::vector<Transaction*> prepared;
      txn_db->GetAllPreparedTransactions(&prepared);
      ASSERT_EQ(prepared.size(), 1U);
      ASSERT_EQ(prepared[0]->GetName(), "wup");
      ASSERT_OK(prepared[0]->Commit());
      delete prepared[0];
      ASSERT_OK(txn_db->Get(ReadOptions(), "k1", &v));
      ASSERT_EQ(v, "v1");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k2", &v));
      ASSERT_EQ(v, "v2");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k3", &v));
      ASSERT_EQ(v, "v3");
      delete txn_db;

      // The commit is durable across a clean reopen.
      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      prepared.clear();
      txn_db->GetAllPreparedTransactions(&prepared);
      ASSERT_TRUE(prepared.empty());
      ASSERT_OK(txn_db->Get(ReadOptions(), "k1", &v));
      ASSERT_EQ(v, "v1");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k2", &v));
      ASSERT_EQ(v, "v2");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k3", &v));
      ASSERT_EQ(v, "v3");
      delete txn_db;
    }
  }
}

// A recovered WriteUnprepared transaction whose batches span two WALs is
// registered once, on its first batch's log, and its commit resolves that
// same log. Registering per batch would leave the later WAL pinned after the
// commit: the replay would never fast-forward past it again.
TEST_F(DBCsppCrashSafeTest, WriteUnpreparedAcrossWalsResolvesRegistration) {
  Close();
  for (bool two_queues : {false, true}) {
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(two_queues);
      SCOPED_TRACE(log_index);
      Options options = BaseCrashSafeOptions(dbname_, true, log_index);
      options.two_write_queues = two_queues;
      Destroy(options);
      TransactionDBOptions txn_opts;
      txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
      std::string arg = two_queues ? "two_queues" : "one_queue";
      if (log_index) {
        arg += "_log_index";
      }
      ASSERT_EQ(RunCrashChild(dbname_,
                              "WriteUnpreparedPendingPrepareAcrossWals", arg),
                0);
      TransactionDB* txn_db = nullptr;
      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
      uint64_t off = 0;
      ASSERT_NE(impl->TEST_FindMinPendingPos(&off), 0U);
      std::vector<Transaction*> prepared;
      txn_db->GetAllPreparedTransactions(&prepared);
      ASSERT_EQ(prepared.size(), 1U);
      ASSERT_EQ(prepared[0]->GetName(), "wup");
      ASSERT_OK(prepared[0]->Commit());
      delete prepared[0];
      // One registration, one resolution: no log stays pinned, so the WALs
      // are reclaimable and the next recovery can skip past them.
      ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), 0U);
      std::string v;
      ASSERT_OK(txn_db->Get(ReadOptions(), "k1", &v));
      ASSERT_EQ(v, "v1");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k2", &v));
      ASSERT_EQ(v, "v2");
      ASSERT_OK(txn_db->Get(ReadOptions(), "k3", &v));
      ASSERT_EQ(v, "v3");
      delete txn_db;
    }
  }
}

// A WriteUnprepared transaction that never reached Prepare is rolled back on
// recovery, over every replayed batch.
TEST_F(DBCsppCrashSafeTest, WriteUnpreparedUnpreparedRolledBackOnRecovery) {
  Close();
  for (bool two_queues : {false, true}) {
    for (bool log_index : {false, true}) {
      SCOPED_TRACE(two_queues);
      SCOPED_TRACE(log_index);
      Options options = BaseCrashSafeOptions(dbname_, true, log_index);
      options.two_write_queues = two_queues;
      Destroy(options);
      TransactionDBOptions txn_opts;
      txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
      std::string arg = two_queues ? "two_queues" : "one_queue";
      if (log_index) {
        arg += "_log_index";
      }
      ASSERT_EQ(RunCrashChild(dbname_, "WriteUnpreparedUnpreparedOnly", arg),
                0);
      TransactionDB* txn_db = nullptr;
      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      std::vector<Transaction*> prepared;
      txn_db->GetAllPreparedTransactions(&prepared);
      ASSERT_TRUE(prepared.empty());
      // The rolled-back transaction never becomes a real one, so recovery
      // must resolve its registration: nothing may stay pinned, or every
      // later recovery would replay from its first batch.
      auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
      auto* tracker = impl->logs_with_prep_tracker();
      uint64_t off = 0;
      ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), 0U);
      ASSERT_EQ(tracker->FindMinLogContainingOutstandingPrep(), 0U);
      ASSERT_EQ(tracker->TEST_LogsWithPrepSize(), 0U);
      // With nothing pending, the next write publishes past the rolled-back
      // transaction instead of stopping at its first batch.
      PublishedSeqOnDisk pinned, advanced;
      ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
      ASSERT_OK(txn_db->Put(WriteOptions(), "after", "1"));
      ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &advanced));
      ASSERT_TRUE(advanced.wal_number > pinned.wal_number ||
                  (advanced.wal_number == pinned.wal_number &&
                   advanced.wal_offset > pinned.wal_offset));
      std::string v;
      ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
      ASSERT_EQ(v, "1");
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k1", &v).IsNotFound());
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k2", &v).IsNotFound());
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k3", &v).IsNotFound());
      delete txn_db;

      ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k1", &v).IsNotFound());
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k2", &v).IsNotFound());
      ASSERT_TRUE(txn_db->Get(ReadOptions(), "k3", &v).IsNotFound());
      // Same on the next incarnation: the registration is resolved again and
      // nothing accumulates.
      impl = static_cast<DBImpl*>(txn_db->GetRootDB());
      ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), 0U);
      delete txn_db;
    }
  }
}

TEST_F(DBCsppCrashSafeTest, WriteUnpreparedSkipPrepareCommitKeepsPin) {
  Close();
  // Two write queues make the leftover Convert get refused and the WAL get
  // replayed from its start, which hides the bug.
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
    std::string arg = log_index ? "one_queue_log_index" : "one_queue";
    ASSERT_EQ(RunCrashChild(dbname_, "WriteUnpreparedSkipPrepareCommit", arg),
              0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_GT(rec.wal_offset, 0U);
    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
    ASSERT_EQ(v, "1");
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "k1", &v).IsNotFound());
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "k2", &v).IsNotFound());
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    ASSERT_EQ(prepared[0]->GetName(), "wup");
    ASSERT_OK(prepared[0]->Commit());
    delete prepared[0];
    ASSERT_OK(txn_db->Get(ReadOptions(), "k1", &v));
    ASSERT_EQ(v, "v1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "k2", &v));
    ASSERT_EQ(v, "v2");
    delete txn_db;
  }
}

// Plain DB::Open: allow_2pc() is false, so this is the legacy non-2PC fast
// path. The WriteCommitted variant is tested right below.
TEST_F(DBCsppCrashSafeTest, FastRecoveryWithoutTwoPcSeeksPastPublishedData) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "FastRecoveryWithoutPrepare"), 0);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.wal_offset, 0U);

  std::atomic<uint64_t> seek_off{0};
  std::atomic<int> seeks{0};
  std::atomic<int> replayed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
        seek_off.store(*static_cast<uint64_t*>(p));
        ++seeks;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void*) { ++replayed; });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // The whole WAL is covered by the published cursor: recovery seeks to it and
  // replays no record.
  ASSERT_EQ(seeks.load(), 1);
  ASSERT_EQ(seek_off.load(), rec.wal_offset);
  ASSERT_EQ(replayed.load(), 0);
  for (int i = 0; i < 100; ++i) {
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), "k" + std::to_string(i), &v));
    ASSERT_EQ(v, "v");
  }
  delete db;
}

// The WriteCommitted path (allow_2pc() && !seq_per_batch_) skips by published
// sequence instead of by position, and its prepares clamp the published cursor
// to a record position. Covers both WAL formats: the seek target of the
// log-index kind is one raw header before the published offset.
TEST_F(DBCsppCrashSafeTest, WriteCommittedFastRecoverySeeksPastPublishedData) {
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedFastRecovery",
                            log_index ? "log-index" : ""), 0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_GT(rec.wal_offset, 0U);
    ASSERT_EQ(rec.wal_offset_kind, log_index ? 2U : 1U);

    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    ASSERT_EQ(replayed.load(), 0);
    for (int i = 0; i < 100; ++i) {
      std::string v;
      ASSERT_OK(txn_db->Get(ReadOptions(), "k" + std::to_string(i), &v));
      ASSERT_EQ(v, "v");
    }
    delete txn_db;
  }
}

// A WAL older than the cursor holds only data the cursor has already passed.
// It must not be opened at all: the second incarnation recovers from the end of
// the first WAL, so its own write lands in a new WAL and leaves the first one
// behind. Only the cursor WAL is read; the data of both incarnations comes from
// the converted leftovers.
TEST_F(DBCsppCrashSafeTest, WriteCommittedSkipsWholeWalBeforeCursor) {
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    const char* arg = log_index ? "log-index" : "";
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedFormatSeed", arg), 0);
    PublishedSeqOnDisk seed;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &seed));
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedWalAfterRecovery", arg), 0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_EQ(rec.wal_offset_kind, log_index ? 2U : 1U);

    // Exactly two WALs are on disk: the first incarnation's, older than the
    // cursor WAL, and the cursor WAL itself.
    std::vector<uint64_t> wals;
    std::vector<std::string> children;
    ASSERT_OK(env_->GetChildren(dbname_, &children));
    for (const auto& child : children) {
      uint64_t number;
      FileType type;
      if (ParseFileName(child, &number, &type) && type == kWalFile) {
        wals.push_back(number);
      }
    }
    std::sort(wals.begin(), wals.end());
    ASSERT_EQ(wals.size(), 2U);
    ASSERT_EQ(wals[0], seed.wal_number);
    ASSERT_EQ(wals[1], rec.wal_number);
    ASSERT_LT(wals[0], rec.wal_number);

    std::atomic<int> opened{0};
    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeReadWal", [&](void*) { ++opened; });
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The older WAL is not opened at all, not merely replayed without effect.
    ASSERT_EQ(opened.load(), 1);
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    ASSERT_EQ(replayed.load(), 0);
    ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, wals[0])).ok());
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "old", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "tail", &v));
    ASSERT_EQ(v, "2");
    delete txn_db;
  }
}

// The prepare is the first record of the log-index WAL. Its published offset
// is kRawLogPrefixSize + sizeof(log::RawRecHeader), which is a legal record
// position and must not be read as "no position": recovery seeks to
// kRawLogPrefixSize and replays from the record itself, so the prepared
// transaction is rebuilt.
TEST_F(DBCsppCrashSafeTest, WriteCommittedLogIndexFirstRecordPrepareIsRecovered) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  Destroy(options);
  ASSERT_EQ(
      RunCrashChild(dbname_, "WriteCommittedLogIndexPendingPrepare"), 0);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 2U);
  ASSERT_EQ(rec.wal_offset, log::kRawLogPrefixSize + sizeof(log::RawRecHeader));

  std::atomic<uint64_t> seek_off{1};
  std::atomic<int> seeks{0};
  std::atomic<int> replayed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
        seek_off.store(*static_cast<uint64_t*>(p));
        ++seeks;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void*) { ++replayed; });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(seeks.load(), 1);
  ASSERT_EQ(seek_off.load(), log::kRawLogPrefixSize);
  ASSERT_EQ(replayed.load(), 2);
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "after", &v));
  ASSERT_EQ(v, "2");
  ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_EQ(prepared[0]->GetName(), "first");
  ASSERT_OK(prepared[0]->Commit());
  delete prepared[0];
  ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
}

// Without the sidecar there is no published cursor: Open stamps a fresh one
// (pubseq 0) and a leftover memtable makes the conversion check fail, so the
// whole WAL is replayed and nothing is seeked past.
TEST_F(DBCsppCrashSafeTest, WriteCommittedDeletedSidecarReplaysWholeWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedPendingPrepare"), 0);
  ASSERT_FALSE(ListLeftovers(options, dbname_).empty());
  ASSERT_OK(env_->DeleteFile(CrashSafePubSeqFileName(dbname_)));

  std::atomic<int> seeks{0};
  std::atomic<int> replayed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:Before", [&](void*) { ++seeks; });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void*) { ++replayed; });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(seeks.load(), 0);
  ASSERT_GT(replayed.load(), 1);
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
  ASSERT_EQ(v, "1");
  ASSERT_OK(txn_db->Get(ReadOptions(), "after", &v));
  ASSERT_EQ(v, "2");
  // The prepare is rebuilt by the replay, not by a leftover.
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Commit());
  delete prepared[0];
  ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
  // The next incarnation gets a cursor and the format back.
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_GT(rec.pubseq, 0U);
}

// The sidecar kind and the format of the WAL the cursor points into can
// disagree. Deleting the sidecar after a log-index crash makes the next
// incarnation replay and keep the pending prepare under a classic option, so
// its new sidecar says classic while the cursor is pinned to the prepare in the
// old log-index WAL. Recovery must translate the offset with the format of that
// file rather than with the sidecar's kind. The reverse direction cannot be
// constructed: a classic WAL replayed under a log-index option is refused by
// design, see ClassicWalToLogIndexWithoutSidecarIsNotSupported.
TEST_F(DBCsppCrashSafeTest, WriteCommittedCursorKindDiffersFromWalFormat) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedLogIndexPendingPrepareInWal", ""), 0);
  PublishedSeqOnDisk seed;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &seed));
  ASSERT_EQ(seed.wal_offset_kind, 2U);
  ASSERT_GT(seed.wal_offset, 4 * sizeof(log::RawRecHeader));

  ASSERT_OK(env_->DeleteFile(CrashSafePubSeqFileName(dbname_)));
  ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedReopenClassicKeepsPending", ""), 0);
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  // The sidecar now says classic, but the cursor is still the prepare's
  // position in the old log-index WAL.
  ASSERT_EQ(rec.wal_offset_kind, 1U);
  ASSERT_LT(rec.wal_number, rec.kind_since_wal);
  ASSERT_EQ(rec.wal_number, seed.wal_number);
  ASSERT_EQ(rec.wal_offset, seed.wal_offset);

  std::atomic<uint64_t> seek_off{0};
  std::atomic<int> seeks{0};
  std::atomic<int> replayed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
        seek_off.store(*static_cast<uint64_t*>(p));
        ++seeks;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void*) { ++replayed; });
  SyncPoint::GetInstance()->EnableProcessing();
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(seeks.load(), 1);
  // Kind 2: the file's own format, not the sidecar's kind 1.
  ASSERT_EQ(seek_off.load(), PublishedRecordStart(rec.wal_offset, 2));
  ASSERT_GT(seek_off.load(), 0U);
  // The pending prepare in the old WAL, and after2 in the WAL of the second
  // incarnation.
  ASSERT_EQ(replayed.load(), 2);
  std::string v;
  ASSERT_OK(txn_db->Get(ReadOptions(), "after2", &v));
  ASSERT_EQ(v, "3");
  // seed was flushed by the second incarnation's full replay; both the flush
  // and this read go through the cspp memtable/table implementation.
  ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
  ASSERT_EQ(v, "s");
  // The first transaction was rolled back, its data must stay invisible.
  ASSERT_TRUE(txn_db->Get(ReadOptions(), "oldkey", &v).IsNotFound());
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_OK(prepared[0]->Commit());
  delete prepared[0];
  ASSERT_OK(txn_db->Get(ReadOptions(), "prep", &v));
  ASSERT_EQ(v, "v");
  delete txn_db;
}

// A format switch is done by Open itself (KindPrep) and restarts the WAL, so
// the next crash leaves a log in the new format and a cursor in that format.
// Tested in both directions.
TEST_F(DBCsppCrashSafeTest, WriteCommittedKindSwitchAcrossCrashesUsesNewWalFormat) {
  for (bool to_log_index : {false, true}) {
    SCOPED_TRACE(to_log_index);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, true, to_log_index);
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedFormatSeed",
                            to_log_index ? "" : "log-index"), 0);
    PublishedSeqOnDisk seed;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &seed));
    ASSERT_EQ(seed.wal_offset_kind, to_log_index ? 1U : 2U);
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedAfterKindSwitch",
                            to_log_index ? "log-index" : ""), 0);
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    ASSERT_EQ(rec.wal_offset_kind, to_log_index ? 2U : 1U);

    std::atomic<uint64_t> seek_off{0};
    std::atomic<int> seeks{0};
    std::atomic<int> replayed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "CrashSafeRecover::SeekToFileOffset:Before", [&](void* p) {
          seek_off.store(*static_cast<uint64_t*>(p));
          ++seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void*) { ++replayed; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(seeks.load(), 1);
    ASSERT_EQ(seek_off.load(),
              PublishedRecordStart(rec.wal_offset, rec.wal_offset_kind));
    ASSERT_EQ(replayed.load(), 0);
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "old", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "new", &v));
    ASSERT_EQ(v, "2");
    delete txn_db;
  }
}

// A commit flushed into the same WAL record as a following prepare is what
// makes MarkCommit's nested Iterate replace src_batch_ before MarkBeginPrepare
// reads it: the commit's own prepare section is replayed first, then B's. The
// memtable_as_log_index run is the one that fails without the restore: B's
// rebuilt prepare is left without the mmap WAL it reads its data from. The
// timestamp run uses a classic WAL and covers MarkCommitWithTimestamp. C is
// prepared first and left pending, so the published cursor stays before A's
// prepare record and recovery actually replays the merged record.
TEST_F(DBCsppCrashSafeTest, WriteCommittedCommitThenPrepareInOneWalRecord) {
  for (const char* mode : {"log-index", "timestamp"}) {
    const bool with_ts = std::strcmp(mode, "timestamp") == 0;
    const bool log_index = !with_ts;
    SCOPED_TRACE(mode);
    Close();
    Options options = BaseCrashSafeOptions(dbname_, !with_ts, log_index);
    if (with_ts) {
      // Matches the child: CSpp refuses the timestamp comparator. This run
      // uses a classic WAL and covers the MarkCommitWithTimestamp path only.
      options.memtable_factory = std::make_shared<SkipListFactory>();
      options.table_factory = Options().table_factory;
    }
    options.create_missing_column_families = with_ts;
    Destroy(options);
    ASSERT_EQ(RunCrashChild(dbname_, "WriteCommittedCommitBeforePrepareInOneRecord", mode), 0);

    std::vector<ColumnFamilyDescriptor> cfs = {
        ColumnFamilyDescriptor(kDefaultColumnFamilyName, options)};
    ColumnFamilyOptions ts_opts(options);
    if (with_ts) {
      ts_opts.comparator = test::BytewiseComparatorWithU64TsWrapper();
      cfs.emplace_back("tscf", ts_opts);
    }
    std::vector<ColumnFamilyHandle*> handles;
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, cfs, &handles,
                                  &txn_db));
    ColumnFamilyHandle* ts_cf = with_ts ? handles[1] : handles[0];

    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
    ASSERT_EQ(v, "1");
    // A was committed before the crash; its data comes from the leftover.
    if (with_ts) {
      uint64_t read_ts_int = 200;
      std::string read_ts;
      PutFixed64(&read_ts, read_ts_int);
      Slice read_ts_slice = read_ts;
      ReadOptions ro;
      ro.timestamp = &read_ts_slice;
      ASSERT_OK(txn_db->Get(ro, ts_cf, "a", &v));
    } else {
      ASSERT_OK(txn_db->Get(ReadOptions(), "a", &v));
    }
    ASSERT_EQ(v, "1");
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "b", &v).IsNotFound());
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepC", &v).IsNotFound());
    // B's prepare shared the WAL record with A's commit; a clobbered
    // src_batch_ would either corrupt or lose it.
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 2U);
    for (Transaction* txn : prepared) {
      ASSERT_OK(txn->Commit());
      delete txn;
    }
    ASSERT_OK(txn_db->Get(ReadOptions(), "b", &v));
    ASSERT_EQ(v, "1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "prepC", &v));
    ASSERT_EQ(v, "v");
    for (auto* h : handles) {
      delete h;
    }
    delete txn_db;
  }
}

namespace {

// Contract for MemTableRep::CreateRangeDelMemTableRep(), which the factories
// exercised here implement:
// Create a range-tombstone rep; nullptr selects MemTable's SkipList fallback.
// MemTable owns the returned object and destroys it before this main rep.
// It may borrow the main rep's storage. Only the main rep receives
// MarkReadOnly/MarkFlushed notifications.
// Implement the InsertKeyValue* variants selected by the write options,
// GetIterator, ApproximateNumEntries and ApproximateMemoryUsage. Point Get
// is not used on this rep.
// Iteration must use the main rep's internal-key ordering and preserve
// sequence versions: keys are kTypeRangeDeletion start keys, values are
// exclusive end user keys. Honor the main rep's recovery visibility cutoff.
// Accept the main rep's insertion value format, including WAL-backed values,
// and return decoded end keys from the iterator.
// Do not count shared memory already reported by the main rep in
// ApproximateMemoryUsage.
// If the main rep supports ConvertToSST or crash recovery, it must also
// persist/restore these tombstones and their counts, key and sequence bounds.

// Reuse the same state checks for prepared recovery and full WAL replay.
struct RangeDelRecoveryDB {
  Options options;
  TransactionDB* db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  const int cf;
  const bool mixed;

  RangeDelRecoveryDB(const std::string& path, const json& config)
      : cf(config.at("cf")), mixed(config.value("mixed", false)) {
    const std::string factory = config.at("factory");
    const bool full_replay = config.value("full_replay", false);
    options = BaseCrashSafeOptions(path, factory != "SkipList" && !full_replay,
                                  config.at("log_index"));
    options.create_missing_column_families = true;
    options.avoid_flush_during_recovery = !full_replay;
    if (factory == "SkipList") {
      options.memtable_factory = Options().memtable_factory;
      options.table_factory = Options().table_factory;
    } else if (factory == "OffsetSkipList") {
      SetupOsl(&options, true);
    }
  }

  ~RangeDelRecoveryDB() { Close(); }

  Status Open(const std::string& path) {
    const std::vector<ColumnFamilyDescriptor> cfs = {{"default", options}, {"other", options}};
    TransactionDBOptions txn_options;
    txn_options.write_policy = TxnDBWritePolicy::WRITE_COMMITTED;
    return TransactionDB::Open(options, txn_options, path, cfs, &handles, &db);
  }

  void Close() {
    if (db == nullptr) {
      handles.clear();
      return;
    }
    for (auto* handle : handles) {
      EXPECT_OK(db->DestroyColumnFamilyHandle(handle));
    }
    handles.clear();
    delete db;
    db = nullptr;
  }

  void Check(bool applied) {
    for (auto* handle : handles) {
      std::map<std::string, std::string> expected = {
          {"a", "old"}, {"b", "old"}, {"c", "old"}, {"d", "old"}, {"e", "old"}};
      if (applied && handle == handles[cf]) {
        expected.erase("b");
        if (mixed) {
          expected["c"] = "after";
        } else {
          expected.erase("c");
        }
      }
      for (const char* key : {"a", "b", "c", "d", "e"}) {
        std::string value;
        const Status s = db->Get(ReadOptions(), handle, key, &value);
        const auto found = expected.find(key);
        if (found == expected.end()) {
          ASSERT_TRUE(s.IsNotFound()) << key << ": " << s.ToString();
        } else {
          ASSERT_OK(s);
          ASSERT_EQ(value, found->second) << key;
        }
      }
      std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handle));
      it->SeekToFirst();
      for (const auto& row : expected) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(it->key().ToString(), row.first);
        ASSERT_EQ(it->value().ToString(), row.second);
        it->Next();
      }
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
      it->SeekToLast();
      for (auto row = expected.rbegin(); row != expected.rend(); ++row) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(it->key().ToString(), row->first);
        ASSERT_EQ(it->value().ToString(), row->second);
        it->Prev();
      }
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
    }
  }
};

void CheckRangeDelPreparedRecovery(const std::string& path, const json& config) {
  SCOPED_TRACE(config.dump());
  RangeDelRecoveryDB state(path, config);
  ASSERT_OK(DestroyDB(path, state.options));
  ASSERT_EQ(RunCrashChild(path, "RangeDelPrepare", config.dump()), 0);
  if (config.at("second_crash")) {
    ASSERT_EQ(RunCrashChild(path, "RangeDelPreparedReopen", config.dump()), 0);
  }
  ASSERT_OK(state.Open(path));
  std::vector<Transaction*> prepared;
  state.db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  std::unique_ptr<Transaction> txn(prepared[0]);
  ASSERT_EQ(txn->GetName(), "range_prepared");
  ASSERT_TRUE(txn->GetWriteBatch()->GetWriteBatch()->HasDeleteRange());
  ASSERT_EQ(txn->GetWriteBatch()->GetWriteBatch()->Count(), state.mixed ? 3 : 1);
  ASSERT_NO_FATAL_FAILURE(state.Check(false));
  const bool commit = config.at("commit");
  ASSERT_OK(commit ? txn->Commit() : txn->Rollback());
  txn.reset();
  ASSERT_NO_FATAL_FAILURE(state.Check(commit));
  for (auto* handle : state.handles) {
    ASSERT_OK(state.db->Flush(FlushOptions(), handle));
  }
  ASSERT_NO_FATAL_FAILURE(state.Check(commit));
  state.Close();
  ASSERT_OK(state.Open(path));
  prepared.clear();
  state.db->GetAllPreparedTransactions(&prepared);
  ASSERT_TRUE(prepared.empty());
  ASSERT_NO_FATAL_FAILURE(state.Check(commit));
}

}  // namespace

TEST_F(CrashChild, DISABLED_RangeDelPrepare) {
  const json config = json::parse(arg_);
  RangeDelRecoveryDB state(dbname_, config);
  ASSERT_OK(state.Open(dbname_));
  WriteOptions wo;
  wo.sync = true;
  for (auto* handle : state.handles) {
    for (const char* key : {"a", "b", "c", "d", "e"}) {
      ASSERT_OK(state.db->Put(wo, handle, key, "old"));
    }
    ASSERT_OK(state.db->Flush(FlushOptions(), handle));
  }
  auto* handle = state.handles[state.cf];
  if (config.value("full_replay", false)) {
    // Leave only a range deletion in the WAL, covering keys already in SSTs.
    WriteBatch batch;
    ASSERT_OK(batch.DeleteRange(handle, "b", "d"));
    ASSERT_OK(state.db->GetRootDB()->Write(wo, &batch));
    ASSERT_NO_FATAL_FAILURE(state.Check(true));
  } else {
    Transaction* txn = state.db->BeginTransaction(wo);
    ASSERT_OK(txn->SetName("range_prepared"));
    if (state.mixed) {
      ASSERT_OK(txn->Put(handle, "b", "before"));
    }
    // Transaction has no DeleteRange API; exercise the raw prepared batch
    // accepted by the recovery path, without claiming range-lock support.
    ASSERT_OK(txn->GetWriteBatch()->GetWriteBatch()->DeleteRange(handle, "b", "d"));
    if (state.mixed) {
      ASSERT_OK(txn->Put(handle, "c", "after"));
    }
    ASSERT_OK(txn->Prepare());
    ASSERT_NO_FATAL_FAILURE(state.Check(false));
  }
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_RangeDelPreparedReopen) {
  RangeDelRecoveryDB state(dbname_, json::parse(arg_));
  ASSERT_OK(state.Open(dbname_));
  std::vector<Transaction*> prepared;
  state.db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  ASSERT_TRUE(prepared[0]->GetWriteBatch()->GetWriteBatch()->HasDeleteRange());
  ASSERT_EQ(prepared[0]->GetWriteBatch()->GetWriteBatch()->Count(), state.mixed ? 3 : 1);
  ASSERT_NO_FATAL_FAILURE(state.Check(false));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, RangeDelPreparedRecovery) {
  Close();
  // 80 combinations, including the ordinary SkipList/WAL recovery baseline.
  for (const char* factory : {"SkipList", "CSPPMemTab", "OffsetSkipList"}) {
    for (bool log_index : {false, true}) {
      if (std::strcmp(factory, "SkipList") == 0 && log_index) {
        continue;
      }
      for (int cf : {0, 1}) {
        for (bool mixed : {false, true}) {
          for (bool commit : {false, true}) {
            for (bool second_crash : {false, true}) {
              const json config = {
                  {"factory", factory}, {"log_index", log_index},
                  {"cf", cf}, {"mixed", mixed}, {"commit", commit},
                  {"second_crash", second_crash}};
              ASSERT_NO_FATAL_FAILURE(CheckRangeDelPreparedRecovery(dbname_, config));
            }
          }
        }
      }
    }
  }
}

TEST_F(DBCsppCrashSafeTest, RangeDelFullWalReplay) {
  Close();
  for (const char* factory : {"CSPPMemTab", "OffsetSkipList"}) {
    for (bool log_index : {false, true}) {
      for (int cf : {0, 1}) {
        const json config = {{"factory", factory}, {"log_index", log_index},
                             {"cf", cf}, {"full_replay", true}};
        SCOPED_TRACE(config.dump());
        RangeDelRecoveryDB state(dbname_, config);
        ASSERT_OK(DestroyDB(dbname_, state.options));
        ASSERT_EQ(RunCrashChild(dbname_, "RangeDelPrepare", config.dump()), 0);
        for (int reopen = 0; reopen != 2; ++reopen) {
          std::atomic<int> converted{0};
          SyncPoint::GetInstance()->SetCallBack(
              "MemTableRep::ConvertToSST:Before", [&](void*) { ++converted; });
          SyncPoint::GetInstance()->EnableProcessing();
          const Status s = state.Open(dbname_);
          SyncPoint::GetInstance()->DisableProcessing();
          SyncPoint::GetInstance()->ClearAllCallBacks();
          ASSERT_OK(s);
          // Full replay converts the pure RangeDel memtable; the second Open
          // reads the persisted result without converting again.
          ASSERT_EQ(converted.load(), reopen == 0 ? 1 : 0);
          ASSERT_NO_FATAL_FAILURE(state.Check(true));
          for (auto* handle : state.handles) {
            uint64_t count = 0;
            ASSERT_TRUE(state.db->GetIntProperty(
                handle, "rocksdb.num-entries-active-mem-table", &count));
            ASSERT_EQ(count, 0U);
            ASSERT_TRUE(state.db->GetIntProperty(
                handle, "rocksdb.num-immutable-mem-table", &count));
            ASSERT_EQ(count, 0U);
          }
          state.Close();
        }
      }
    }
  }
}

TEST_F(CrashChild, DISABLED_WritePreparedCrashRecovery) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_.find("log_index") != std::string::npos);
  options.two_write_queues = arg_.find("two_queues") != std::string::npos;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  const std::string value(128, 'v');
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", value));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("committed"));
  ASSERT_OK(txn->Put("committed", value));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->Commit());
  delete txn;
  txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(txn->SetName("in_doubt"));
  ASSERT_OK(txn->Put("prepared", value));
  ASSERT_OK(txn->Prepare());
  ::_exit(0);
}

TEST_F(CrashChild, DISABLED_WritePreparedOldPrepareSurvivesNewCommit) {
  Options options = BaseCrashSafeOptions(dbname_, true, arg_.find("log_index") != std::string::npos);
  options.two_write_queues = arg_.find("two_queues") != std::string::npos;
  TransactionDBOptions txn_opts;
  txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
  const std::string value(128, 'v');
  ASSERT_OK(txn_db->Put(WriteOptions(), "seed", value));
  TransactionOptions to;
  to.skip_prepare = false;
  Transaction* old_txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(old_txn->SetName("in_doubt"));
  ASSERT_OK(old_txn->Put("prepared", value));
  ASSERT_OK(old_txn->Prepare());
  Transaction* new_txn = txn_db->BeginTransaction(WriteOptions(), to);
  ASSERT_OK(new_txn->SetName("committed"));
  ASSERT_OK(new_txn->Put("committed", value));
  ASSERT_OK(new_txn->Prepare());
  ASSERT_OK(new_txn->Commit());
  delete new_txn;
  PublishedSeqOnDisk rec;
  ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
  ASSERT_GT(rec.pubseq, old_txn->GetId());
  // The newer transaction's commit and this sequence are published, but the
  // cursor stays at the older prepare record.
  auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  uint64_t off = 0;
  ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), rec.wal_number);
  ASSERT_EQ(off, rec.wal_offset);
  std::string v;
  ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepared", &v).IsNotFound());
  ::_exit(0);
}

void DBCsppCrashSafeTest::CheckWritePreparedCrashRecovery(const char* child_test) {
  Close();
  const std::string value(128, 'v');
  for (bool two_queues : {false, true}) {
    for (bool log_index : {false, true}) {
      for (bool commit : {false, true}) {
        SCOPED_TRACE(two_queues);
        SCOPED_TRACE(log_index);
        SCOPED_TRACE(commit);
        Options options = BaseCrashSafeOptions(dbname_, true, log_index);
        options.two_write_queues = two_queues;
        SidePluginRepo repo;
        repo.Put("default", Options().table_factory);
        repo.Put("converted", options.table_factory);
        options.table_factory = PluginFactorySP<TableFactory>::AcquirePlugin(
            "Dispatch", {{"default", "$default"}}, repo);
        DispatcherTableBackPatch(options.table_factory.get(), repo);
        Destroy(options);
        std::string arg = two_queues ? "two_queues" : "one_queue";
        if (log_index) {
          arg += "_log_index";
        }
        ASSERT_EQ(RunCrashChild(dbname_, child_test, arg), 0);
        PublishedSeqOnDisk rec;
        ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
        ASSERT_GT(rec.pubseq, 0U);
        bool converted = false;
        SyncPoint::GetInstance()->SetCallBack(
            "CrashSafeRecover::AfterConvertBeforeAddFile",
            [&](void*) { converted = true; });
        SyncPoint::GetInstance()->EnableProcessing();
        TransactionDBOptions txn_opts;
        txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
        TransactionDB* txn_db = nullptr;
        ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_EQ(converted, !two_queues);
        LogFlush(txn_db->GetDBOptions().info_log);
        std::string log;
        ASSERT_OK(ReadFileToString(env_, dbname_ + "/LOG", &log));
        if (two_queues) {
          ASSERT_NE(log.find("seq_per_batch && two_write_queues"), std::string::npos);
        } else {
          ASSERT_NE(log.find("Crash-safe recover Convert leftover, WAL tail"), std::string::npos);
        }
        std::string v;
        ASSERT_OK(txn_db->Get(ReadOptions(), "seed", &v));
        ASSERT_EQ(v, value);
        ASSERT_OK(txn_db->Get(ReadOptions(), "committed", &v));
        ASSERT_EQ(v, value);
        ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepared", &v).IsNotFound());
        std::vector<Transaction*> prepared;
        txn_db->GetAllPreparedTransactions(&prepared);
        ASSERT_EQ(prepared.size(), 1U);
        ASSERT_EQ(prepared[0]->GetName(), "in_doubt");
        {
          std::unique_ptr<Iterator> it(txn_db->NewIterator(ReadOptions()));
          it->Seek("prepared");
          ASSERT_OK(it->status());
          ASSERT_TRUE(!it->Valid() || it->key() != "prepared");
        }
        if (commit) {
          ASSERT_OK(prepared[0]->Commit());
          ASSERT_OK(txn_db->Get(ReadOptions(), "prepared", &v));
          ASSERT_EQ(v, value);
        } else {
          ASSERT_OK(prepared[0]->Rollback());
          ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepared", &v).IsNotFound());
        }
        delete prepared[0];
        {
          std::unique_ptr<Iterator> it(txn_db->NewIterator(ReadOptions()));
          it->Seek("prepared");
          ASSERT_OK(it->status());
          ASSERT_EQ(it->Valid() && it->key() == "prepared", commit);
          if (commit) {
            ASSERT_EQ(it->value(), value);
          }
        }
        delete txn_db;
        ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
        prepared.clear();
        txn_db->GetAllPreparedTransactions(&prepared);
        ASSERT_TRUE(prepared.empty());
        if (commit) {
          ASSERT_OK(txn_db->Get(ReadOptions(), "prepared", &v));
          ASSERT_EQ(v, value);
        } else {
          ASSERT_TRUE(txn_db->Get(ReadOptions(), "prepared", &v).IsNotFound());
        }
        delete txn_db;
      }
    }
  }
}

// WritePrepared registers the prepare record position, so the published
// cursor is clamped to it until the transaction is resolved. Unlike
// WriteCommitted, resolution happens after the commit write, so the cursor
// moves on the next write rather than within the commit itself.
TEST_F(DBCsppCrashSafeTest, WritePreparedPrepareRegistersPendingPosition) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
    ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));

    TransactionOptions to;
    to.skip_prepare = false;
    Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
    ASSERT_OK(txn->SetName("pending"));
    ASSERT_OK(txn->Put("prep", "v"));
    ASSERT_OK(txn->Prepare());

    // The published cursor stops at the prepare record, which is exactly the
    // position reported by the tracker.
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    uint64_t pending_off = 0;
    ASSERT_EQ(impl->TEST_FindMinPendingPos(&pending_off), rec.wal_number);
    ASSERT_EQ(pending_off, rec.wal_offset);
    ASSERT_GT(pending_off, 0U);
    ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 1U);

    // A later write is published, but the cursor cannot pass the prepare.
    ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
    PublishedSeqOnDisk pinned;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
    ASSERT_EQ(pinned.wal_number, rec.wal_number);
    ASSERT_EQ(pinned.wal_offset, rec.wal_offset);
    ASSERT_GT(pinned.pubseq, rec.pubseq);

    ASSERT_OK(txn->Commit());
    ASSERT_EQ(impl->TEST_FindMinPendingPos(nullptr), 0U);
    ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 0U);

    // The registration is gone, so the next write publishes its own end.
    ASSERT_OK(txn_db->Put(WriteOptions(), "later", "3"));
    PublishedSeqOnDisk tail;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &tail));
    ASSERT_EQ(tail.wal_number, rec.wal_number);
    ASSERT_GT(tail.wal_offset, rec.wal_offset);
    delete txn;
    delete txn_db;
  }
}

TEST_F(DBCsppCrashSafeTest, WritePreparedRollbackResolvesCursor) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
    ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
    TransactionOptions to;
    to.skip_prepare = false;
    Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
    ASSERT_OK(txn->SetName("pending"));
    ASSERT_OK(txn->Put("prep", "v"));
    ASSERT_OK(txn->Prepare());
    PublishedSeqOnDisk pinned;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
    uint64_t off = 0;
    ASSERT_EQ(impl->TEST_FindMinPendingPos(&off), pinned.wal_number);
    ASSERT_EQ(off, pinned.wal_offset);

    ASSERT_OK(txn->Rollback());
    ASSERT_EQ(impl->TEST_FindMinPendingPos(nullptr), 0U);
    ASSERT_EQ(impl->TEST_OutstandingPrep(pinned.wal_number), 0U);
    ASSERT_OK(txn_db->Put(WriteOptions(), "after", "2"));
    PublishedSeqOnDisk tail;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &tail));
    ASSERT_EQ(tail.wal_number, pinned.wal_number);
    ASSERT_GT(tail.wal_offset, pinned.wal_offset);
    std::string v;
    ASSERT_TRUE(txn_db->Get(ReadOptions(), "prep", &v).IsNotFound());
    delete txn;
    delete txn_db;
  }
}

// WriteUnprepared registers only the first unprepared batch: it is the
// earliest record that replay of the unresolved transaction needs. Later
// batches and the prepare marker cannot move the pin.
TEST_F(DBCsppCrashSafeTest, WriteUnpreparedRegistersFirstUnpreparedBatch) {
  Close();
  for (bool log_index : {false, true}) {
    SCOPED_TRACE(log_index);
    Options options = BaseCrashSafeOptions(dbname_, true, log_index);
    Destroy(options);
    TransactionDBOptions txn_opts;
    txn_opts.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_opts, dbname_, &txn_db));
    auto* impl = static_cast<DBImpl*>(txn_db->GetRootDB());
    ASSERT_OK(txn_db->Put(WriteOptions(), "seed", "1"));
    TransactionOptions to;
    to.skip_prepare = false;
    to.write_batch_flush_threshold = 1;
    Transaction* txn = txn_db->BeginTransaction(WriteOptions(), to);
    ASSERT_OK(txn->SetName("wup"));
    ASSERT_OK(txn->Put("k1", "v1"));
    // The threshold is checked before appending, so the k1 batch is flushed
    // by the next write.
    ASSERT_OK(txn->Put("k2", "v2"));
    PublishedSeqOnDisk rec;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &rec));
    uint64_t pending_off = 0;
    ASSERT_EQ(impl->TEST_FindMinPendingPos(&pending_off), rec.wal_number);
    ASSERT_EQ(pending_off, rec.wal_offset);
    ASSERT_GT(pending_off, 0U);
    ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 1U);

    // The prepare batch is not a new registration and cannot move the pin.
    ASSERT_OK(txn->Prepare());
    ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 1U);
    PublishedSeqOnDisk pinned;
    ASSERT_TRUE(ReadPublishedSeqFile(dbname_, &pinned));
    ASSERT_EQ(pinned.wal_number, rec.wal_number);
    ASSERT_EQ(pinned.wal_offset, rec.wal_offset);
    ASSERT_GT(pinned.pubseq, rec.pubseq);

    ASSERT_OK(txn->Commit());
    ASSERT_EQ(impl->TEST_FindMinPendingPos(nullptr), 0U);
    ASSERT_EQ(impl->TEST_OutstandingPrep(rec.wal_number), 0U);
    std::string v;
    ASSERT_OK(txn_db->Get(ReadOptions(), "k1", &v));
    ASSERT_EQ(v, "v1");
    ASSERT_OK(txn_db->Get(ReadOptions(), "k2", &v));
    ASSERT_EQ(v, "v2");
    delete txn;
    delete txn_db;
  }
}

TEST_F(DBCsppCrashSafeTest, WritePreparedCrashRecovery) {
  CheckWritePreparedCrashRecovery("WritePreparedCrashRecovery");
}

TEST_F(DBCsppCrashSafeTest, WritePreparedOldPrepareSurvivesNewCommit) {
  CheckWritePreparedCrashRecovery("WritePreparedOldPrepareSurvivesNewCommit");
}

TEST_F(DBCsppCrashSafeTest, AfterConvertCloseSecondFlushInject) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("b", "2"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("c", "3"));
  std::atomic<int> converts{0};
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::ConvertToSST:Status", [&converts](void* arg) {
        if (converts.fetch_add(1) >= 1) {
          *static_cast<Status*>(arg) = Status::IOError("close second");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Close();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(env_->FileExists(CrashSafePubSeqFileName(dbname_)));
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a"), "1");
  ASSERT_EQ(Get("b"), "2");
  ASSERT_EQ(Get("c"), "3");
}

TEST_F(CrashChild, DISABLED_DualCfLeftoverConvertsBoth) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  std::vector<ColumnFamilyHandle*> hs;
  std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, options}, {"one", options}};
  ASSERT_OK(DB::Open(options, dbname_, cfs, &hs, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[0], "d", "1"));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[1], "c", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, DualCfLeftoverConvertsBoth) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  CreateAndReopenWithCF({"one"}, options);
  Close();
  ASSERT_EQ(RunCrashChild(dbname_, "DualCfLeftoverConvertsBoth"), 1);
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "one"},
                                        options));
  ASSERT_EQ(Get(0, "d"), "1");
  ASSERT_EQ(Get(1, "c"), "2");
  ASSERT_GE(CountL0(db_, kDefaultColumnFamilyName), 1);
  ASSERT_GE(CountL0(db_, "one"), 1);
}

TEST_F(CrashChild, DISABLED_AtomicFlushDualCfLeftoverConvertsBoth) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  std::vector<ColumnFamilyHandle*> hs;
  std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, options}, {"one", options}};
  ASSERT_OK(DB::Open(options, dbname_, cfs, &hs, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[0], "d", "1"));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[1], "c", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, AtomicFlushDualCfLeftoverConvertsBoth) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  CreateAndReopenWithCF({"one"}, options);
  Close();
  ASSERT_EQ(RunCrashChild(dbname_, "AtomicFlushDualCfLeftoverConvertsBoth"), 1);
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "one"},
                                        options));
  ASSERT_EQ(Get(0, "d"), "1");
  ASSERT_EQ(Get(1, "c"), "2");
  ASSERT_GE(CountL0(db_, kDefaultColumnFamilyName), 1);
  ASSERT_GE(CountL0(db_, "one"), 1);
}

TEST_F(CrashChild, DISABLED_AtomicFlushManifestWindow) {
  ASSERT_EQ(arg_.size(), 2U);
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.atomic_flush = true;
  if (arg_[0] == '1') SetupOsl(&options, true);
  DB* child_db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  const std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, options}, {"one", options}};
  ASSERT_OK(DB::Open(options, dbname_, cfs, &handles, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), handles[0], "default-key", "one"));
  ASSERT_OK(child_db->Put(WriteOptions(), handles[1], "other-key", "two"));
  SyncPoint::GetInstance()->SetCallBack(
      arg_[1] == '0' ? "FlushJob::BeforeManifest" : "FlushJob::AfterManifest",
      [](void*) { ::_exit(42); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(child_db->Flush(FlushOptions(), handles));
  ::_exit(1);
}

TEST_F(DBCsppCrashSafeTest, AtomicFlushCrashAcrossManifestCommit) {
  Close();
  for (bool osl : {false, true}) {
    for (bool committed : {false, true}) {
      SCOPED_TRACE(osl);
      SCOPED_TRACE(committed);
      Options options = BaseCrashSafeOptions(dbname_, true, false);
      options.atomic_flush = true;
      if (osl) SetupOsl(&options, true);
      Destroy(options);
      ASSERT_OK(TryReopen(options));
      CreateAndReopenWithCF({"one"}, options);
      Close();
      const std::string arg = std::string(osl ? "1" : "0") +
                              (committed ? "1" : "0");
      ASSERT_EQ(RunCrashChild(dbname_, "AtomicFlushManifestWindow", arg), 42);
      const auto registered = ListLeftovers(options, dbname_);
      ASSERT_GE(registered.size(), 2U);
      for (const auto& path : registered) ASSERT_OK(env_->FileExists(path));
      std::atomic<int> converted{0};
      SyncPoint::GetInstance()->SetCallBack(
          "MemTableRep::ConvertToSST:After",
          [&](void*) { ++converted; });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(TryReopenWithColumnFamilies(
          {kDefaultColumnFamilyName, "one"}, options));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_EQ(converted.load(), committed ? 0 : 2);
      ASSERT_EQ(Get(0, "default-key"), "one");
      ASSERT_EQ(Get(1, "other-key"), "two");
      ASSERT_EQ(CountL0(db_, kDefaultColumnFamilyName), 1);
      ASSERT_EQ(CountL0(db_, "one"), 1);
      std::vector<LiveFileMetaData> files;
      db_->GetLiveFilesMetaData(&files);
      ASSERT_EQ(files.size(), 2U);
      for (const auto& file : files) {
        const std::string path = MakeTableFileName(dbname_, file.file_number);
        ASSERT_OK(env_->FileExists(path));
        ASSERT_EQ(std::count(registered.begin(), registered.end(), path),
                  committed ? 0 : 1);
      }
      Close();
      ASSERT_OK(TryReopenWithColumnFamilies(
          {kDefaultColumnFamilyName, "one"}, options));
      ASSERT_EQ(Get(0, "default-key"), "one");
      ASSERT_EQ(Get(1, "other-key"), "two");
      ASSERT_EQ(CountL0(db_, kDefaultColumnFamilyName), 1);
      ASSERT_EQ(CountL0(db_, "one"), 1);
      Close();
    }
  }
}

TEST_F(CrashChild, DISABLED_DroppedCfLeftoverSkipped) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  std::vector<ColumnFamilyHandle*> hs;
  std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, options}, {"one", options}};
  ASSERT_OK(DB::Open(options, dbname_, cfs, &hs, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[0], "keep", "1"));
  ASSERT_OK(child_db->Put(WriteOptions(), hs[1], "drop", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, DroppedCfLeftoverSkipped) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  CreateAndReopenWithCF({"one"}, options);
  Close();
  ASSERT_EQ(RunCrashChild(dbname_, "DroppedCfLeftoverSkipped"), 1);
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "one"},
                                        options));
  ASSERT_EQ(Get(0, "keep"), "1");
  ASSERT_EQ(Get(1, "drop"), "2");
  ASSERT_OK(Flush(0));
  const auto registered = dbfull()->GetVersionSet()->GetColumnFamilySet()
                              ->GetColumnFamily(1)->GetMemTableFiles();
  ASSERT_FALSE(registered.empty());
  const std::string left1 = MakeTableFileName(dbname_, *registered.begin());
  ASSERT_FALSE(left1.empty());
  const std::string bak = left1 + ".bak";
  CopyFile(left1, bak);
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  Close();
  if (::access(left1.c_str(), F_OK) != 0) {
    ASSERT_EQ(::rename(bak.c_str(), left1.c_str()), 0);
  } else {
    ::unlink(bak.c_str());
  }
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("keep"), "1");
  ASSERT_EQ(dbfull()->GetVersionSet()->GetColumnFamilySet()
                ->GetColumnFamily(1), nullptr);
  const auto leftovers = ListLeftovers(options, dbname_);
  ASSERT_EQ(std::count(leftovers.begin(), leftovers.end(), left1), 0);
}

TEST_F(CrashChild, DISABLED_MultiChunkAfterCommitStillReadable) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.memtable_factory.reset(NewCSPPMemTabForPlain(
      R"({"mem_cap":16777216,"convert_to_sst":"kFileMmap","chunk_size":4096})"));
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 199) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(child_db->Put(WriteOptions(), "k" + std::to_string(i),
                            std::string(80, 'v')));
  }
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, MultiChunkAfterCommitStillReadable) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.memtable_factory.reset(NewCSPPMemTabForPlain(
      R"({"mem_cap":16777216,"convert_to_sst":"kFileMmap","chunk_size":4096})"));
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "MultiChunkAfterCommitStillReadable"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("k0").size(), 80U);
  ASSERT_EQ(Get("k199").size(), 80U);
}

TEST_F(CrashChild, DISABLED_OslMultiChunkAfterCommitStillReadable) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 399) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  for (int i = 0; i < 400; ++i) {
    ASSERT_OK(child_db->Put(WriteOptions(), "ok" + std::to_string(i),
                            std::string(8192, 'o')));
  }
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, OslMultiChunkAfterCommitStillReadable) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "OslMultiChunkAfterCommitStillReadable"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("ok0").size(), 8192U);
  ASSERT_EQ(Get("ok399").size(), 8192U);
}

TEST_F(CrashChild, DISABLED_OslFirstChunkAfterCommitReadable) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "osl1", "v"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, OslFirstChunkAfterCommitReadable) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  SetupOsl(&options, true);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "OslFirstChunkAfterCommitReadable"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("osl1"), "v");
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  ASSERT_EQ(metadata.levels[0].files.size(), 1U);
  ASSERT_TRUE(metadata.levels[0].files[0].marked_for_compaction);
}

TEST_F(CrashChild, DISABLED_WalSwitchKeepsTail) {
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  std::atomic<int> pubs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit", [&pubs](void*) {
        if (pubs.fetch_add(1) >= 1) {
          ::_exit(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "old", "1"));
  ASSERT_OK(static_cast<DBImpl*>(child_db)->TEST_SwitchWAL());
  ASSERT_OK(child_db->Put(WriteOptions(), "neu", "2"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, WalSwitchKeepsTail) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "WalSwitchKeepsTail"), 1);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("old"), "1");
  ASSERT_EQ(Get("neu"), "2");
}

TEST_F(CrashChild, DISABLED_LeftoverLogRefUnbindFallsBackToWal) {
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterCommit",
      [](void*) { ::_exit(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  DB* child_db = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &child_db));
  ASSERT_OK(child_db->Put(WriteOptions(), "rb", "ok"));
  ::_exit(0);
}

TEST_F(DBCsppCrashSafeTest, LeftoverLogRefUnbindFallsBackToWal) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, true);
  Destroy(options);
  ASSERT_EQ(RunCrashChild(dbname_, "LeftoverLogRefUnbindFallsBackToWal"), 1);
  auto leftovers = ListLeftovers(options, dbname_);
  ASSERT_FALSE(leftovers.empty());
  const int fd = ::open(leftovers[0].c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  terark::DFA_MmapHeader hdr{};
  ASSERT_EQ(::pread(fd, &hdr, sizeof(hdr), 0),
            static_cast<ssize_t>(sizeof(hdr)));
  auto* cs = reinterpret_cast<uint32_t*>(hdr.reserved);
  ASSERT_EQ(cs[0], 0x50505343U);
  uint64_t fake_fileno = 999999;
  const size_t wal0 = offsetof(terark::DFA_MmapHeader, reserved) + 16;
  ASSERT_EQ(::pwrite(fd, &fake_fileno, sizeof(fake_fileno),
                     static_cast<off_t>(wal0)),
            static_cast<ssize_t>(sizeof(fake_fileno)));
  ::close(fd);
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("rb"), "ok");
}

// Non-AVX builds hit AfterOddGeneration.
#if !defined(__AVX__)
TEST_F(DBCsppCrashSafeTest, CloseWaitsForStatsPublication) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.stats_dump_period_sec = 0;
  options.stats_persist_period_sec = 1;
  options.persist_stats_to_disk = true;
  options.statistics = CreateDBStatistics();
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  SyncPoint::GetInstance()->LoadDependency({
      {"CloseWaitsForStatsPublication:Publishing",
       "CloseWaitsForStatsPublication:BeginClose"},
      {"Timer::WaitForTaskCompleteIfNecessary:TaskExecuting",
       "CloseWaitsForStatsPublication:Resume"},
  });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PersistPublishedSequence:AfterOddGeneration", [](void*) {
        TEST_SYNC_POINT("CloseWaitsForStatsPublication:Publishing");
        TEST_SYNC_POINT("CloseWaitsForStatsPublication:Resume");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("CloseWaitsForStatsPublication:BeginClose");
  ASSERT_OK(db_->Close());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->LoadDependency({});
  Close();
}
#endif  // !__AVX__

TEST_F(DBCsppCrashSafeTest, InFlightFlushThenClose) {
  Close();
  Options options = BaseCrashSafeOptions(dbname_, true, false);
  options.max_background_flushes = 1;
  Destroy(options);
  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put("if", "1"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("tail", "2"));
  test::SleepingBackgroundTask sleeping_task;
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table", [&](void*) { sleeping_task.DoSleep(); });
  SyncPoint::GetInstance()->EnableProcessing();
  FlushOptions fo;
  fo.wait = false;
  const Status flush_status = db_->Flush(fo);
  const bool paused = !sleeping_task.TimedWaitUntilSleeping(10 * 1000000);
  if (!flush_status.ok() || !paused) sleeping_task.WakeUp();
  ASSERT_OK(flush_status);
  ASSERT_TRUE(paused);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushMemTable:AfterScheduleFlush",
      [&](void*) { sleeping_task.WakeUp(); });
  std::thread closer([&] { Close(); });
  sleeping_task.WaitUntilDone();
  closer.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("if"), "1");
  ASSERT_EQ(Get("tail"), "2");
}
#endif  // !OS_WIN

// A queried prefix range must return an exact count, in particular when the
// prefix ends with 0xff so that its successor carries. Under a reverse
// comparator the same byte interval (end, beg] also holds the key `beg`.
TEST_F(DBCsppCrashSafeTest, PrefixCountExactForPrefixRange) {
  Close();
  for (bool reverse : {false, true}) {
    SCOPED_TRACE(reverse ? "reverse" : "forward");
    Options options = BaseCrashSafeOptions(dbname_, false, false);
    if (reverse) options.comparator = ReverseBytewiseComparator();
    options.memtable_factory.reset(NewCSPPMemTabForPlain(
        R"({"mem_cap":16777216,"convert_to_sst":"kDontConvert",)"
        R"("enableApproximateNumEntries":true,"prefix_cnt_len":2})"));
    InternalKeyComparator icmp(options.comparator);
    ImmutableOptions ioptions(options);
    MutableCFOptions moptions(options);
    WriteBufferManager wb(options.db_write_buffer_size);
    auto mem = std::make_unique<MemTable>(
        icmp, ioptions, moptions, &wb, kMaxSequenceNumber, 0);
    uint64_t seq = 1;
    auto add = [&](const std::string& ukey) {
      ASSERT_OK(mem->Add(seq++, kTypeValue, ukey, "v", nullptr));
    };
    for (int i = 0; i < 4; ++i) add(std::string("\x01\xff", 2) + char('a' + i));
    for (int i = 0; i < 5; ++i) add(std::string("\x02\x00", 2) + char('a' + i));
    for (int i = 0; i < 2; ++i) add(std::string("\x01\xfe", 2) + char('a' + i));
    add(std::string("\x01\xff", 2));  // the exact key, not counted by `beg`+1
    add(std::string("\x01\xfe", 2));  // the exact key, counted under `beg`
    auto ikey = [](const std::string& ukey) {
      return InternalKey(ukey, kMaxSequenceNumber, kValueTypeForSeek)
          .Encode()
          .ToString();
    };
    const std::string p01fd("\x01\xfd", 2);
    const std::string p01fe("\x01\xfe", 2);
    const std::string p01ff("\x01\xff", 2);
    const std::string p0200("\x02\x00", 2);
    if (!reverse) {
      // [0x01ff, 0x0200) holds the keys with prefix 0x01ff and nothing else,
      // even though the prefix ends with 0xff.
      ASSERT_EQ(mem->ApproximateStats(ikey(p01ff), ikey(p0200)).count, 5U);
      ASSERT_EQ(mem->ApproximateStats(ikey(p01fe), ikey(p01ff)).count, 3U);
    } else {
      // [0x0200, 0x01ff) is the byte interval (0x01ff, 0x0200]: the keys of
      // prefix 0x01ff above the exact key 0x01ff, and no key 0x0200.
      ASSERT_EQ(mem->ApproximateStats(ikey(p0200), ikey(p01ff)).count, 4U);
      // (0x01fd, 0x01fe] holds only the exact key 0x01fe.
      ASSERT_EQ(mem->ApproximateStats(ikey(p01fe), ikey(p01fd)).count, 1U);
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
#if !defined(OS_WIN)
  if (argc == 5 && std::strcmp(argv[1], "--crash-child") == 0) {
    ROCKSDB_NAMESPACE::crash_child_db = argv[3];
    ROCKSDB_NAMESPACE::crash_child_arg = argv[4];
    ::testing::GTEST_FLAG(filter) = std::string("CrashChild.DISABLED_") + argv[2];
    ::testing::GTEST_FLAG(also_run_disabled_tests) = true;
    ::alarm(30);
    const int result = RUN_ALL_TESTS();
    // Every child action must reach its explicit _exit, not just finish a test.
    return result == 0 ? 126 : 125;
  }
#endif
  return RUN_ALL_TESTS();
}
