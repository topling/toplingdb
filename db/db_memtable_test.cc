//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <memory>
#include <string>

#include "db/db_test_util.h"
#include "db/memtable.h"
#include "db/range_del_aggregator.h"
#include "db/write_batch_internal.h"
#include "port/stack_trace.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/slice_transform.h"
#include "test_util/mock_time_env.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

class DBMemTableTest : public DBTestBase {
 public:
  DBMemTableTest() : DBTestBase("db_memtable_test", /*env_do_fsync=*/true) {}
};

class MockMemTableRep : public MemTableRep {
 public:
  explicit MockMemTableRep(Allocator* allocator, MemTableRep* rep)
      : MemTableRep(allocator), rep_(rep), num_insert_with_hint_(0) {}

  KeyHandle Allocate(const size_t len, char** buf) override {
    return rep_->Allocate(len, buf);
  }

  void Insert(KeyHandle handle) override { rep_->Insert(handle); }

  void InsertWithHint(KeyHandle handle, void** hint) override {
    num_insert_with_hint_++;
    EXPECT_NE(nullptr, hint);
    last_hint_in_ = *hint;
    rep_->InsertWithHint(handle, hint);
    last_hint_out_ = *hint;
  }

  bool InsertKeyValue(uint64_t tag, const Slice& ukey, const Slice& value) override {
    return rep_->InsertKeyValue(tag, ukey, value);
  }

  bool InsertKeyValueWithHint(uint64_t tag, const Slice& ukey,
                              const Slice& value, void** hint) override {
    num_insert_with_hint_++;
    EXPECT_NE(nullptr, hint);
    last_hint_in_ = *hint;
    bool ret = rep_->InsertKeyValueWithHint(tag, ukey, value, hint);
    last_hint_out_ = *hint;
    return ret;
  }

  bool Contains(const Slice& key) const override { return rep_->Contains(key); }

  void InitSetMemTableAsLogIndex(bool b) override {
    rep_->InitSetMemTableAsLogIndex(b);
  }

  void Get(const ReadOptions& ro, const LookupKey& k, void* callback_args,
           bool (*callback_func)(void* arg, const KeyValuePair&)) override {
    rep_->Get(ro, k, callback_args, callback_func);
  }

  size_t ApproximateMemoryUsage() override {
    return rep_->ApproximateMemoryUsage();
  }

  Iterator* GetIterator(Arena* arena) override {
    return rep_->GetIterator(arena);
  }

  bool NeedsUserKeyCompareInGet() const override { return rep_->NeedsUserKeyCompareInGet(); }

  void FinishHint(void* hint) override {
    ++num_finish_hint_;
    rep_->FinishHint(hint);
  }

  int num_finish_hint() const { return num_finish_hint_; }
  void* last_hint_in() { return last_hint_in_; }
  void* last_hint_out() { return last_hint_out_; }
  int num_insert_with_hint() { return num_insert_with_hint_; }

 private:
  std::unique_ptr<MemTableRep> rep_;
  void* last_hint_in_;
  void* last_hint_out_;
  int num_insert_with_hint_;
  int num_finish_hint_ = 0;
};

extern MemTableRepFactory* NewCSPPMemTabForPlain(const std::string&);
static std::shared_ptr<MemTableRepFactory> g_cspp_fac;

class MockMemTableRepFactory : public MemTableRepFactory {
 public:
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger) override {
    return CreateMemTableRep(cmp, allocator, transform, logger, 0);
  }

  virtual MemTableRep* CreateMemTableRep(
      const std::string& level0_dir,
      const MutableCFOptions& mcfo,
      const MemTableRep::KeyComparator& cmp, Allocator* allocator,
      const SliceTransform* transform, Logger* logger,
      uint32_t column_family_id) override {
    last_column_family_id_ = column_family_id;
    if (g_cspp_fac) {
      auto ucmp = cmp.icomparator()->user_comparator();
      if (IsBytewiseComparator(ucmp)) {
        auto rep = g_cspp_fac->CreateMemTableRep
          (level0_dir, mcfo, cmp, allocator, transform, logger, column_family_id);
        mock_rep_ = new MockMemTableRep(allocator, rep);
        printf("CSPPMemTable, cmp = %s\n", ucmp->Name());
        return mock_rep_;
      }
      fprintf(stderr, "MemTableTest skip %s\n", ucmp->Name());
    }
    SkipListFactory factory;
    MemTableRep* skiplist_rep =
        factory.CreateMemTableRep(cmp, allocator, transform, logger);
    mock_rep_ = new MockMemTableRep(allocator, skiplist_rep);
    return mock_rep_;
  }

  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger,
                                 uint32_t column_family_id) override {
    MutableCFOptions mcfo;
    return CreateMemTableRep("/tmp", mcfo, cmp, allocator, transform, logger,
                             column_family_id);
  }

  const char* Name() const override { return "MockMemTableRepFactory"; }

  MockMemTableRep* rep() { return mock_rep_; }

  bool IsInsertConcurrentlySupported() const override { return false; }

  uint32_t GetLastColumnFamilyId() { return last_column_family_id_; }

 private:
  MockMemTableRep* mock_rep_;
  // workaround since there's no std::numeric_limits<uint32_t>::max() yet.
  uint32_t last_column_family_id_ = static_cast<uint32_t>(-1);
};

class TestPrefixExtractor : public SliceTransform {
 public:
  const char* Name() const override { return "TestPrefixExtractor"; }

  Slice Transform(const Slice& key) const override {
    const char* p = separator(key);
    if (p == nullptr) {
      return Slice();
    }
    return Slice(key.data(), p - key.data() + 1);
  }

  bool InDomain(const Slice& key) const override {
    return separator(key) != nullptr;
  }

  bool InRange(const Slice& /*key*/) const override { return false; }

 private:
  const char* separator(const Slice& key) const {
    return reinterpret_cast<const char*>(memchr(key.data(), '_', key.size()));
  }
};

// Test that ::Add properly returns false when inserting duplicate keys
TEST_F(DBMemTableTest, DuplicateSeq) {
  SequenceNumber seq = 123;
  std::string value;
  MergeContext merge_context;
  Options options;
  options.memtable_as_log_index = false;
  InternalKeyComparator ikey_cmp(options.comparator);
  ReadRangeDelAggregator range_del_agg(&ikey_cmp,
                                       kMaxSequenceNumber /* upper_bound */);

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */);

  // Write some keys and make sure it returns false on duplicates
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the type should still cause the duplicatae key
  ASSERT_TRUE(
      mem->Add(seq, kTypeMerge, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the seq number will make the key fresh
  ASSERT_OK(mem->Add(seq + 1, kTypeMerge, "key", "value2",
                     nullptr /* kv_prot_info */));
  // Test with different types for duplicate keys
  ASSERT_TRUE(
      mem->Add(seq, kTypeDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());
  ASSERT_TRUE(
      mem->Add(seq, kTypeSingleDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());

  // Test the duplicate keys under stress
  for (int i = 0; i < 10000; i++) {
    bool insert_dup = i % 10 == 1;
    if (!insert_dup) {
      seq++;
    }
    Status s = mem->Add(seq, kTypeValue, "foo", "value" + std::to_string(seq),
                        nullptr /* kv_prot_info */);
    if (insert_dup) {
      ASSERT_TRUE(s.IsTryAgain());
    } else {
      ASSERT_OK(s);
    }
  }
  delete mem;

  // Test with InsertWithHint
  options.memtable_insert_with_hint_prefix_extractor.reset(
      new TestPrefixExtractor());  // which uses _ to extract the prefix
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */);
  // Insert a duplicate key with _ in it
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */)
          .IsTryAgain());
  delete mem;

  // Test when InsertConcurrently will be invoked
  options.allow_concurrent_memtable_write = true;
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */);
  MemTablePostProcessInfo post_process_info;
  ASSERT_OK(mem->Add(seq, kTypeValue, "key", "value",
                     nullptr /* kv_prot_info */, true, &post_process_info));
  ASSERT_TRUE(mem->Add(seq, kTypeValue, "key", "value",
                       nullptr /* kv_prot_info */, true, &post_process_info)
                  .IsTryAgain());
  delete mem;
}

// A simple test to verify that the concurrent merge writes is functional
TEST_F(DBMemTableTest, ConcurrentMergeWrite) {
  int num_ops = 1000;
  std::string value;
  MergeContext merge_context;
  Options options;
  // A merge operator that is not sensitive to concurrent writes since in this
  // test we don't order the writes.
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();
  options.memtable_as_log_index = false;

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  options.allow_concurrent_memtable_write = true;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */);

  // Put 0 as the base
  PutFixed64(&value, static_cast<uint64_t>(0));
  ASSERT_OK(mem->Add(0, kTypeValue, "key", value, nullptr /* kv_prot_info */));
  value.clear();

  // Write Merge concurrently
  ROCKSDB_NAMESPACE::port::Thread write_thread1([&]() {
    MemTablePostProcessInfo post_process_info1;
    std::string v1;
    for (int seq = 1; seq < num_ops / 2; seq++) {
      PutFixed64(&v1, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v1, nullptr /* kv_prot_info */,
                         true, &post_process_info1));
      v1.clear();
    }
    mem->BatchPostProcess(post_process_info1);
  });
  ROCKSDB_NAMESPACE::port::Thread write_thread2([&]() {
    MemTablePostProcessInfo post_process_info2;
    std::string v2;
    for (int seq = num_ops / 2; seq < num_ops; seq++) {
      PutFixed64(&v2, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v2, nullptr /* kv_prot_info */,
                         true, &post_process_info2));
      v2.clear();
    }
    mem->BatchPostProcess(post_process_info2);
  });
  write_thread1.join();
  write_thread2.join();

  Status status;
  ReadOptions roptions;
  SequenceNumber max_covering_tombstone_seq = 0;
  ParsedInternalKey lkey("key", kMaxSequenceNumber, kValueTypeForSeek);
  PinnableSlice pin;
  bool res = mem->Get(lkey, &pin, /*columns=*/nullptr, /*timestamp=*/nullptr,
                      &status, &merge_context, &max_covering_tombstone_seq,
                      roptions, false /* immutable_memtable */);
  ASSERT_OK(status);
  ASSERT_TRUE(res);
  uint64_t ivalue = DecodeFixed64(pin.data());
  uint64_t sum = 0;
  for (int seq = 0; seq < num_ops; seq++) {
    sum += seq;
  }
  ASSERT_EQ(ivalue, sum);

  delete mem;
}

TEST_F(DBMemTableTest, InsertWithHint) {
  if (g_cspp_fac) {
    return; // skip this test for cspp
  }
  Options options;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory.reset(new MockMemTableRepFactory());
  options.memtable_insert_with_hint_prefix_extractor.reset(
      new TestPrefixExtractor());
  options.env = env_;
  Reopen(options);
  MockMemTableRep* rep =
      reinterpret_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
          ->rep();
  ASSERT_OK(Put("foo_k1", "foo_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_foo = rep->last_hint_out();
  ASSERT_OK(Put("foo_k2", "foo_v2"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("foo_k3", "foo_v3"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("bar_k1", "bar_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_bar = rep->last_hint_out();
  ASSERT_NE(hint_foo, hint_bar);
  ASSERT_OK(Put("bar_k2", "bar_v2"));
  ASSERT_EQ(hint_bar, rep->last_hint_in());
  ASSERT_EQ(hint_bar, rep->last_hint_out());
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_OK(Put("NotInPrefixDomain", "vvv"));
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_EQ("foo_v1", Get("foo_k1"));
  ASSERT_EQ("foo_v2", Get("foo_k2"));
  ASSERT_EQ("foo_v3", Get("foo_k3"));
  ASSERT_EQ("bar_v1", Get("bar_k1"));
  ASSERT_EQ("bar_v2", Get("bar_k2"));
  ASSERT_EQ("vvv", Get("NotInPrefixDomain"));
}

TEST_F(DBMemTableTest, SerialBatchHintAcrossPrefixes) {
  Options options = CurrentOptions();
  options.allow_concurrent_memtable_write = false;
  options.memtable_as_log_index = false;
  auto factory = std::make_shared<MockMemTableRepFactory>();
  options.memtable_factory = factory;
  options.memtable_insert_with_hint_prefix_extractor.reset(new TestPrefixExtractor());
  DestroyAndReopen(options);
  auto* rep = factory->rep();

  WriteBatch batch;
  ASSERT_OK(batch.Put("a_1", "v"));
  ASSERT_OK(batch.Delete("b_1"));
  ASSERT_OK(batch.Put("plain", "v"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  if (g_cspp_fac) {
    // One writer token spans both prefixes and the out-of-domain key.
    ASSERT_EQ(3, rep->num_insert_with_hint());
    ASSERT_NE(nullptr, rep->last_hint_in());
    ASSERT_EQ(1, rep->num_finish_hint());
    ASSERT_OK(Put("next", "v"));
    ASSERT_EQ(nullptr, rep->last_hint_in());
    ASSERT_EQ(2, rep->num_finish_hint());
  } else {
    // SkipList keeps independent per-prefix hints across batches.
    ASSERT_EQ(2, rep->num_insert_with_hint());
    ASSERT_EQ(nullptr, rep->last_hint_in());
    ASSERT_EQ(0, rep->num_finish_hint());
  }
}

TEST_F(DBMemTableTest, ConcurrentBatchPublication) {
  Options options;
  options.memtable_factory = std::make_shared<SkipListFactory>();
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable mem(cmp, ioptions, MutableCFOptions(options), &wb, kMaxSequenceNumber, 0);

  // Publish one-entry batches in arbitrary order. Once published, a sequence
  // must remain covered even if a slower writer finishes an older batch.
  constexpr int kWriters = 4, kBatches = 8192;
  std::atomic<SequenceNumber> next{1};
  port::Thread writers[kWriters];
  for (auto& writer : writers) {
    writer = port::Thread([&] {
      MemTablePostProcessInfo post;
      post.num_entries = 1;
      for (int i = 0; i < kBatches; ++i) {
        post.first_seqno = post.largest_seqno = next.fetch_add(1, std::memory_order_relaxed);
        mem.BatchPostProcess(post);
        ASSERT_GE(mem.largest_seqno(), post.largest_seqno);
      }
    });
  }
  for (auto& writer : writers) {
    writer.join();
  }
  ASSERT_EQ(1U, mem.GetFirstSequenceNumber());
  ASSERT_EQ(1U, mem.GetEarliestSequenceNumber());
  ASSERT_EQ(kWriters * kBatches, mem.largest_seqno());
  ASSERT_EQ(kWriters * kBatches, mem.num_entries());
}

TEST_F(DBMemTableTest, ConcurrentBatchSequenceBounds) {
  Options options;
  options.memtable_as_log_index = false;
  options.memtable_factory = std::make_shared<SkipListFactory>();
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable mem(cmp, ioptions, MutableCFOptions(options), &wb, kMaxSequenceNumber, 0);

  // Interleave two writers. Each writer's sequence is nondecreasing, but
  // the second writer lowers both minima after the first one has started.
  MemTablePostProcessInfo a, b;
  ASSERT_OK(mem.Add(20, kTypeValue, "x", "v", nullptr, true, &a));
  ASSERT_OK(mem.AddRangeDel(10, "a", "b", nullptr, &b));
  ASSERT_OK(mem.Add(10, kTypeValue, "c", "v", nullptr, true, &b));
  ASSERT_OK(mem.AddRangeDel(21, "d", "e", nullptr, &a));
  ASSERT_OK(mem.Add(11, kTypeDeletion, "f", Slice(), nullptr, true, &b));
  ASSERT_TRUE(mem.IsEmpty());
  ASSERT_EQ(kMaxSequenceNumber, mem.GetEarliestSequenceNumber());
  ASSERT_EQ(UINT64_MAX, mem.ApproximateOldestKeyTime());
  ASSERT_EQ(20U, a.first_seqno);
  ASSERT_EQ(10U, b.first_seqno);
  ASSERT_EQ(21U, a.largest_seqno);
  ASSERT_EQ(11U, b.largest_seqno);
  mem.BatchPostProcess(a);
  ASSERT_EQ(20U, mem.GetFirstSequenceNumber());
  ASSERT_EQ(20U, mem.GetEarliestSequenceNumber());
  ASSERT_NE(UINT64_MAX, mem.ApproximateOldestKeyTime());
  mem.BatchPostProcess(b);
  ASSERT_EQ(10U, mem.GetFirstSequenceNumber());
  ASSERT_EQ(10U, mem.GetEarliestSequenceNumber());
  ASSERT_EQ(21U, mem.largest_seqno());
  ASSERT_EQ(5U, mem.num_entries());
  ASSERT_EQ(2U, mem.num_range_deletes());
}

TEST_F(DBMemTableTest, ConcurrentBatchOldestKeyTime) {
  struct Clock : MockSystemClock {
    Clock() : MockSystemClock(SystemClock::Default()) {}
    Status GetCurrentTime(int64_t* time) override {
      if (++reads == 1) {
        return Status::IOError("clock unavailable");
      }
      return MockSystemClock::GetCurrentTime(time);
    }
    int reads = 0;
  } clock;
  Options options;
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions ioptions(options);
  ioptions.clock = &clock;
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable mem(cmp, ioptions, MutableCFOptions(options), &wb, kMaxSequenceNumber, 0);

  // A failed clock read leaves the next batch free to try again.
  MemTablePostProcessInfo failed;
  ASSERT_OK(mem.Add(1, kTypeValue, "k", "v", nullptr, true, &failed));
  ASSERT_OK(mem.Add(2, kTypeValue, "k", "v", nullptr, true, &failed));
  mem.BatchPostProcess(failed);
  ASSERT_EQ(UINT64_MAX, mem.ApproximateOldestKeyTime());
  ASSERT_EQ(1, clock.reads);

  MemTablePostProcessInfo a, b, c;
  clock.SetCurrentTime(100);
  ASSERT_OK(mem.Add(10, kTypeValue, "x", "v", nullptr, true, &a));
  ASSERT_TRUE(mem.Add(10, kTypeValue, "x", "v", nullptr, true, &b).IsTryAgain());
  clock.SetCurrentTime(101);
  ASSERT_OK(mem.AddRangeDel(20, "a", "b", nullptr, &b));
  ASSERT_EQ(UINT64_MAX, mem.ApproximateOldestKeyTime());

  // B finishes first. A must still publish its earlier insertion time.
  clock.SetCurrentTime(102);
  mem.BatchPostProcess(b);
  ASSERT_EQ(101U, mem.ApproximateOldestKeyTime());
  clock.SetCurrentTime(105);
  ASSERT_OK(mem.AddRangeDel(11, "c", "d", nullptr, &a));
  mem.BatchPostProcess(a);
  ASSERT_EQ(100U, mem.ApproximateOldestKeyTime());

  ASSERT_OK(mem.Add(30, kTypeValue, "y", "v", nullptr, true, &c));
  mem.BatchPostProcess(c);
  ASSERT_EQ(100U, mem.ApproximateOldestKeyTime());
  ASSERT_EQ(3, clock.reads);
}

TEST_F(DBMemTableTest, ConcurrentBatchPartialFailure) {
  Options options;
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable mem(cmp, ioptions, MutableCFOptions(options), &wb, 5, 0);
  ColumnFamilyMemTablesDefault memtables(&mem);
  for (bool prefix : {false, true}) {
    WriteBatch batch(0, 0, 8, 0);
    WriteBatchInternal::SetSequence(&batch, 10);
    if (prefix) {
      ASSERT_OK(batch.Put("a", "good"));
    }
    ASSERT_OK(batch.Put("b", "bad"));
    // Corrupt only the last value, after computing the per-key checksums.
    const_cast<char*>(batch.Data().data())[batch.GetDataSize() - 1] ^= 1;
    Status s = WriteBatchInternal::InsertInto(&batch, &memtables, nullptr,
                                              nullptr, false, 0, nullptr, true);
    ASSERT_TRUE(s.IsCorruption());
    ASSERT_EQ(prefix ? 1U : 0U, mem.num_entries());
    ASSERT_EQ(prefix ? 10U : 0U, mem.GetFirstSequenceNumber());
    ASSERT_EQ(prefix ? 10U : 0U, mem.largest_seqno());
    ASSERT_EQ(5U, mem.GetEarliestSequenceNumber());
    ASSERT_EQ(prefix, mem.ApproximateOldestKeyTime() != UINT64_MAX);
  }
}

TEST_F(DBMemTableTest, RangeDelAccounting) {
  for (bool concurrent : {false, true}) {
    SCOPED_TRACE(concurrent);
    Options options;
    options.memtable_as_log_index = false;
    options.memtable_factory = std::make_shared<SkipListFactory>();
    options.memtable_max_range_deletions = 2;
    options.allow_concurrent_memtable_write = concurrent;
    InternalKeyComparator cmp(BytewiseComparator());
    ImmutableOptions ioptions(options);
    WriteBufferManager wb(options.db_write_buffer_size);
    MemTable mem(cmp, ioptions, MutableCFOptions(options), &wb, kMaxSequenceNumber, 0);

    MemTablePostProcessInfo post;
    auto* counters = concurrent ? &post : nullptr;
    ASSERT_OK(mem.AddRangeDel(11, "a", "bb", nullptr, counters));
    ASSERT_TRUE(mem.AddRangeDel(11, "a", "bb", nullptr, counters).IsTryAgain());
    if (concurrent) {
      ASSERT_EQ(0U, mem.num_range_deletes());
      mem.BatchPostProcess(post);
    }
    ASSERT_EQ(1U, mem.num_entries());
    ASSERT_EQ(1U, mem.num_range_deletes());
    ASSERT_EQ(0U, mem.num_deletes());
    ASSERT_EQ(9U, mem.raw_key_size());
    ASSERT_EQ(2U, mem.raw_value_size());
    ASSERT_EQ(MemTableRep::EncodeKeyValueSize("a", "bb"), mem.get_data_size());
    ASSERT_EQ(11U, mem.GetFirstSequenceNumber());
    ASSERT_EQ(11U, mem.GetEarliestSequenceNumber());
    ASSERT_FALSE(mem.ShouldScheduleFlush());

    // Concurrent writes may arrive out of sequence.
    post = {};
    ASSERT_OK(mem.AddRangeDel(concurrent ? 7 : 13, "c", "d", nullptr, counters));
    if (concurrent) {
      mem.BatchPostProcess(post);
    }
    ASSERT_EQ(2U, mem.num_entries());
    ASSERT_EQ(2U, mem.num_range_deletes());
    ASSERT_EQ(concurrent ? 7U : 11U, mem.GetFirstSequenceNumber());
    ASSERT_EQ(concurrent ? 7U : 11U, mem.GetEarliestSequenceNumber());
    ASSERT_EQ(concurrent ? 11U : 13U, mem.largest_seqno());
    ASSERT_TRUE(mem.ShouldScheduleFlush());
  }
}

TEST_F(DBMemTableTest, ConcurrentRangeBatchSchedulesFlushPerCF) {
  Options options = CurrentOptions();
  options.unordered_write = true;  // Exercise concurrent insertion with a single writer.
  options.memtable_max_range_deletions = 2;
  CreateAndReopenWithCF({"one", "two"}, options);

  WriteBatch batch;
  ASSERT_OK(batch.DeleteRange(handles_[1], "a", "b"));
  ASSERT_OK(batch.DeleteRange(handles_[2], "a", "b"));
  ASSERT_OK(batch.DeleteRange(handles_[1], "c", "d"));
  ASSERT_OK(batch.DeleteRange(handles_[2], "c", "d"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  auto check_entries = [&](uint64_t expected) {
    for (auto* cf : {handles_[1], handles_[2]}) {
      uint64_t entries;
      ASSERT_TRUE(db_->GetIntProperty(cf, DB::Properties::kNumEntriesActiveMemTable, &entries));
      ASSERT_EQ(expected, entries) << cf->GetName();
    }
  };
  check_entries(2);
  // The next write drains the flush scheduler without touching either CF.
  ASSERT_OK(Put("trigger", "value"));
  check_entries(0);
}

TEST_F(DBMemTableTest, ShouldFlushNowWithoutRangeDel) {
  Options options;
  options.memtable_as_log_index = false;
  options.write_buffer_size = 64 * 1024;
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */);
  std::string value(128, 'v');
  int i = 0;
  for (; i < 2000; ++i) {
    ASSERT_OK(mem->Add(i + 1, kTypeValue, "k" + std::to_string(i), value,
                       nullptr /* kv_prot_info */));
    if (mem->ShouldFlushNow()) {
      break;
    }
  }
  ASSERT_LT(i, 2000);
  delete mem;
}

TEST_F(DBMemTableTest, ColumnFamilyId) {
  // Verifies MemTableRepFactory is told the right column family id.
  Options options;
  options.env = CurrentOptions().env;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory.reset(new MockMemTableRepFactory());
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);

  for (uint32_t cf = 0; cf < 2; ++cf) {
    ASSERT_OK(Put(cf, "key", "val"));
    ASSERT_OK(Flush(cf));
    ASSERT_EQ(
        cf, static_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
                ->GetLastColumnFamilyId());
  }
}

// The hint of a batch pins the writer token of the memtable.
TEST_F(DBMemTableTest, BatchHintWithMerge) {
  Options options = CurrentOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.max_successive_merges = 2;
  if (g_cspp_fac) options.memtable_factory = g_cspp_fac;
  DestroyAndReopen(options);
  WriteBatch batch;
  ASSERT_OK(batch.Put("a", "1"));
  ASSERT_OK(batch.Merge("m", "0"));
  ASSERT_OK(batch.Put("b", "2"));
  for (int i = 1; i < 6; i++) {  // more than max_successive_merges
    ASSERT_OK(batch.Merge("m", std::to_string(i)));
  }
  ASSERT_OK(batch.Put("c", "3"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_EQ("1", Get("a"));
  ASSERT_EQ("2", Get("b"));
  ASSERT_EQ("3", Get("c"));
  ASSERT_EQ("0,1,2,3,4,5", Get("m"));
}

TEST_F(DBMemTableTest, BatchHintWithInplaceUpdate) {
  for (bool callback : {false, true}) {
    Options options = CurrentOptions();
    options.inplace_update_support = true;
    options.allow_concurrent_memtable_write = false;
    if (callback) {
      options.memtable_as_log_index = false;  // not supported
      options.inplace_callback = [](char*, uint32_t*, Slice delta,
                                    std::string* merged) {
        merged->assign(delta.data(), delta.size());
        return UpdateStatus::UPDATED;
      };
    }
    if (g_cspp_fac) options.memtable_factory = g_cspp_fac;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "0"));
    ASSERT_OK(Flush());
    WriteBatch batch;
    ASSERT_OK(batch.Delete("x"));
    ASSERT_OK(batch.Put("a", "1"));  // not in memtable
    ASSERT_OK(batch.Delete("y"));
    ASSERT_OK(batch.Put("a", "2"));  // in memtable
    ASSERT_OK(batch.Delete("z"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_EQ("2", Get("a"));
    ASSERT_EQ("NOT_FOUND", Get("z"));
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  int ret = RUN_ALL_TESTS(); // default MemTableRep
  const char* memtab_opt = getenv("MemTableRepFactory");
  if (nullptr == memtab_opt) {
    memtab_opt = R"(cspp:{"chunk_size":4})"; // default cspp conf
  }
  if (strncmp(memtab_opt, "cspp:", 5) == 0) {
    using namespace ROCKSDB_NAMESPACE;
   #ifdef HAS_TOPLING_CSPP_MEMTABLE
    g_cspp_fac.reset(NewCSPPMemTabForPlain(memtab_opt + 5));
    fprintf(stderr, "MemTableTest: %s\n", memtab_opt);
   #else
    fprintf(stderr, "env MemTableRepFactory is cspp but HAS_TOPLING_CSPP_MEMTABLE is not defined\n");
    return ret;
   #endif
  }
  else {
    return ret;
  }
  return RUN_ALL_TESTS() || ret;
}
