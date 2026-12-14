//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Integration test for secondary catch-up on a tailing-fuse mount.
//
// The primary DB directory (MANIFEST and SSTs) and its WAL directory both
// live on the tailing-fuse mount.  Both DBs use memtable_as_log_index, which
// KeepCatchUpWithPrimary() requires.  The secondary is opened with the same
// wal_dir, KeepCatchUpWithPrimary() runs in a background thread, and a write
// made afterwards must become visible.
//
// The test is skipped unless TEST_TAILING_FUSE_ROOT is set, so `make check`
// is unaffected.  The caller (tools/tailing_fuse_integration_test.sh) mounts
// the daemon and runs the test under a hard timeout.
//
// This file is built by `make auto_all_tests` (it matches *_test.cc).

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#if defined(OS_LINUX)
#include <fcntl.h>
#include <unistd.h>
#endif

#include "db/db_impl/db_impl_secondary.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

namespace ROCKSDB_NAMESPACE {
namespace {

using Clock = std::chrono::steady_clock;

// Owns the DB handles and the tailing thread so that failures in the test
// body still stop tailing and release the DBs.
struct Handles {
  ~Handles() {
    if (secondary != nullptr) {
      secondary->StopCatchUpWithPrimary();
    }
    if (tailing.joinable()) {
      tailing.join();
    }
    if (secondary_db != nullptr) {
      secondary_db->Close().PermitUncheckedError();
      delete secondary_db;
    }
    if (primary != nullptr) {
      primary->Close().PermitUncheckedError();
      delete primary;
    }
  }

  DB* primary = nullptr;
  DB* secondary_db = nullptr;
  DBImplSecondary* secondary = nullptr;
  std::thread tailing;
};

}  // namespace

TEST(TailingFuseIntegrationTest, StopWakesBlockedReaders) {
  const char* root_dir = std::getenv("TEST_TAILING_FUSE_ROOT");
  if (root_dir == nullptr || root_dir[0] == '\0') {
    ROCKSDB_GTEST_SKIP(
        "Set TEST_TAILING_FUSE_ROOT to run this test against a tailing-fuse "
        "mount");
    return;
  }
  const std::string root_path = root_dir;
  const std::string db_path = root_path + "/db";
  const std::string wal_path = root_path + "/wal";
  const std::string secondary_path = root_path + "/db_secondary";

  // A separate filesystem identity keeps the secondary from consulting the
  // in-process writer offset, just as it would in another process.
  struct SecondaryFS : FileSystemWrapper {
    using FileSystemWrapper::FileSystemWrapper;
    const char* Name() const override { return "SecondaryFS"; }
  };
  auto secondary_env = NewCompositeEnv(std::make_shared<SecondaryFS>(FileSystem::Default()));
  Handles h;

  Options options;
  options.create_if_missing = true;
  options.wal_dir = wal_path;
  options.max_open_files = -1;
  options.disable_auto_compactions = true;
  options.memtable_as_log_index = true;

  ASSERT_OK(options.env->CreateDirIfMissing(wal_path));
  ASSERT_OK(options.env->CreateDirIfMissing(secondary_path));
  ASSERT_OK(DB::Open(options, db_path, &h.primary));

  // Flush rotates the WAL, so k0 is read from the SST and k1 below must be
  // delivered by the tailing loop rather than by open-time WAL replay.
  ASSERT_OK(h.primary->Put(WriteOptions(), "k0", "v0"));
  ASSERT_OK(h.primary->Flush(FlushOptions()));
  // Grow the raw reader's buffer during recovery. The single short write
  // below must become visible without another write, timeout, or Stop.
  ASSERT_OK(h.primary->Put(WriteOptions(), "warm", std::string(4096, 'x')));

  Options secondary_options;
  secondary_options.env = secondary_env.get();
  secondary_options.wal_dir = wal_path;
  secondary_options.max_open_files = -1;
  secondary_options.memtable_as_log_index = true;
  // Open replays the MANIFEST and WAL without blocking.  A partial tail is
  // left at its record boundary; KeepCatchUpWithPrimary() resumes there.
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, db_path, secondary_path,
                                &h.secondary_db));
  h.secondary = static_cast_with_check<DBImplSecondary>(h.secondary_db);

  h.tailing = std::thread([&]() {
    h.secondary->KeepCatchUpWithPrimary();
  });

  ASSERT_OK(h.primary->Put(WriteOptions(), "k1", "v1"));
  {
    std::string value;
    const auto deadline = Clock::now() + std::chrono::seconds(30);
    while (Clock::now() < deadline) {
      Status s = h.secondary_db->Get(ReadOptions(), "k1", &value);
      if (s.ok() && value == "v1") {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ("v1", value);
  }

  // Let the tailing loop settle before stopping it.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  const auto start = Clock::now();
  h.secondary->StopCatchUpWithPrimary();
  const auto stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           Clock::now() - start)
                           .count();
  h.tailing.join();
  ASSERT_OK(h.secondary->GetCatchUpExitStatus());
  std::fprintf(stderr, "StopCatchUpWithPrimary() returned in %lld ms\n",
               static_cast<long long>(stop_ms));

  std::string value;
  ASSERT_OK(h.secondary_db->Get(ReadOptions(), "k1", &value));
  ASSERT_EQ("v1", value);
}

#if defined(OS_LINUX)
// SetBlockingRead(false) must wake a read blocked at EOF on the tailing mount.
TEST(TailingFuseIntegrationTest, SetBlockingReadOffWakesBlockedRead) {
  const char* root_dir = std::getenv("TEST_TAILING_FUSE_ROOT");
  if (root_dir == nullptr || root_dir[0] == '\0') {
    ROCKSDB_GTEST_SKIP(
        "Set TEST_TAILING_FUSE_ROOT to run this test against a "
        "tailing-fuse mount");
    return;
  }
  const std::string path = std::string(root_dir) + "/wal/wake-test";
  int wfd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
  ASSERT_GE(wfd, 0);
  ASSERT_EQ(1, write(wfd, "x", 1));

  std::shared_ptr<FileSystem> fs = FileSystem::Default();
  std::unique_ptr<FSSequentialFile> seq;
  IOStatus io = fs->NewSequentialFile(path, FileOptions(), &seq, nullptr);
  ASSERT_TRUE(io.ok()) << io.ToString();
  char buf[16];
  Slice first;
  io = seq->Read(1, IOOptions(), &first, buf, nullptr);
  ASSERT_TRUE(io.ok()) << io.ToString();
  ASSERT_EQ(1, first.size());

  // Blocking is opt-in per file; the next read at wpos waits until it is
  // turned off.
  io = seq->SetBlockingRead(true);
  ASSERT_TRUE(io.ok()) << io.ToString();

  std::atomic<bool> read_done{false};
  std::atomic<ssize_t> read_result{-1};
  std::thread reader([&]() {
    char b[16];
    Slice s;
    IOStatus r = seq->Read(16, IOOptions(), &s, b, nullptr);
    read_result.store(r.ok() ? static_cast<ssize_t>(s.size()) : -2);
    read_done.store(true);
  });
  IOStatus disable;
  for (int i = 0; i < 1000 && !read_done.load(); ++i) {
    disable = seq->SetBlockingRead(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  reader.join();
  EXPECT_TRUE(disable.ok()) << disable.ToString();
  EXPECT_TRUE(read_done.load());
  EXPECT_EQ(0, read_result.load());
  close(wfd);
  unlink(path.c_str());
}
#endif  // OS_LINUX

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
