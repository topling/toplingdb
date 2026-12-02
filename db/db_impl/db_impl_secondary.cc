//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/db_impl/db_impl_secondary.h"

#include <cinttypes>
#include <chrono>
#include <thread>

#include "db/arena_wrapped_db_iter.h"
#include "db/merge_context.h"
#include "db/version_edit_handler.h"
#include "logging/auto_roll_logger.h"
#include "logging/logging.h"
#include "monitoring/perf_context_imp.h"
#include "rocksdb/configurable.h"
#include "test_util/sync_point.h"
#include "util/cast_util.h"
#include "util/write_batch_util.h"

namespace ROCKSDB_NAMESPACE {

DBImplSecondary::DBImplSecondary(const DBOptions& db_options,
                                 const std::string& dbname,
                                 std::string secondary_path)
    : DBImpl(db_options, dbname, false, true, true),
      secondary_path_(std::move(secondary_path)) {
  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Opening the db in secondary mode");
  LogFlush(immutable_db_options_.info_log);
}

DBImplSecondary::~DBImplSecondary() { StopCatchUpWithPrimary(); }

Status DBImplSecondary::Close() {
  {
    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    catch_up_closing_ = true;
  }
  StopCatchUpWithPrimary();
  Status s = DBImpl::Close();
  if (!s.ok()) {
    ROCKS_LOG_WARN(immutable_db_options_.info_log,
                   "Close failed (%s); tailing was stopped and must be "
                   "restarted",
                   s.ToString().c_str());
    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    catch_up_closing_ = false;
  }
  return s;
}

void DBImplSecondary::StopCatchUpWithPrimary() {
  CatchUpState expected = CatchUpState::kRunning;
  if (!catch_up_state_.compare_exchange_strong(
          expected, CatchUpState::kStopping, std::memory_order_acq_rel) &&
      expected == CatchUpState::kIdle) {
    return;
  }

  auto is_idle = [this]() {
    return catch_up_state_.load(std::memory_order_acquire) == CatchUpState::kIdle;
  };

  std::unique_lock<std::mutex> lk(catch_up_state_mutex_);
  while (!is_idle()) {
    lk.unlock();
    DisableBlockingRead();
    lk.lock();
    if (!is_idle()) {
      catch_up_state_.store(CatchUpState::kStopping,
                            std::memory_order_release);
      catch_up_state_cv_.wait_for(lk, std::chrono::milliseconds(10), is_idle);
    }
  }
}

Status DBImplSecondary::GetCatchUpExitStatus() {
  std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
  return catch_up_exit_status_;
}

void DBImplSecondary::DisableBlockingRead() {
  InstrumentedMutexLock lock_guard(&mutex_);
  if (manifest_reader_) {
    manifest_reader_->SetBlockingRead(false);
  }
  for (auto& entry : log_readers_) {
    entry.second->reader_->SetBlockingRead(false);
  }
  bg_cv_.SignalAll();  // the MANIFEST thread may be waiting for the WAL thread
}

Status DBImplSecondary::Recover(
    const std::vector<ColumnFamilyDescriptor>& column_families,
    bool /*readonly*/, bool /*error_if_wal_file_exists*/,
    bool /*error_if_data_exists_in_wals*/, uint64_t*,
    RecoveryContext* /*recovery_ctx*/) {
  mutex_.AssertHeld();
  for (const auto& cf : column_families) {
    if (cf.options.memtable_factory->SupportCrashSafe()) {
      return Status::InvalidArgument(
          "FileMmap memtable is not supported in secondary mode", cf.name);
    }
  }

  JobContext job_context(0);
  Status s;
  s = static_cast<ReactiveVersionSet*>(versions_.get())
          ->Recover(column_families, &manifest_reader_, &manifest_reporter_,
                    &manifest_reader_status_);
  if (!s.ok()) {
    if (manifest_reader_status_) {
      manifest_reader_status_->PermitUncheckedError();
    }
    return s;
  }
  if (immutable_db_options_.paranoid_checks && s.ok()) {
    s = CheckConsistency();
  }
  // Initial max_total_in_memory_state_ before recovery logs.
  max_total_in_memory_state_ = 0;
  for (auto cfd : *versions_->GetColumnFamilySet()) {
    auto* mutable_cf_options = cfd->GetLatestMutableCFOptions();
    max_total_in_memory_state_ += mutable_cf_options->write_buffer_size *
                                  mutable_cf_options->max_write_buffer_number;
  }
  if (s.ok()) {
    default_cf_handle_ = new ColumnFamilyHandleImpl(
        versions_->GetColumnFamilySet()->GetDefault(), this, &mutex_);
    default_cf_internal_stats_ = default_cf_handle_->cfd()->internal_stats();

    std::unordered_set<ColumnFamilyData*> cfds_changed;
    s = FindAndRecoverLogFiles(&cfds_changed, &job_context);
  }

  if (s.IsPathNotFound()) {
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Secondary tries to read WAL, but WAL file(s) have already "
                   "been purged by primary.");
    s = Status::OK();
  }
  // TODO: update options_file_number_ needed?

  job_context.Clean();
  return s;
}

// find new WAL and apply them in order to the secondary instance
Status DBImplSecondary::FindAndRecoverLogFiles(
    std::unordered_set<ColumnFamilyData*>* cfds_changed,
    JobContext* job_context) {
  assert(nullptr != cfds_changed);
  assert(nullptr != job_context);
  Status s;
  std::vector<uint64_t> logs;
  s = FindNewLogNumbers(&logs);
  if (s.ok() && !logs.empty()) {
    SequenceNumber next_sequence(kMaxSequenceNumber);
    s = RecoverLogFiles(logs, &next_sequence, cfds_changed, job_context);
  }
  return s;
}

// List wal_dir and find all new WALs, return these log numbers
Status DBImplSecondary::FindNewLogNumbers(std::vector<uint64_t>* logs) {
  assert(logs != nullptr);
  std::vector<std::string> filenames;
  Status s;
  IOOptions io_opts;
  io_opts.do_not_recurse = true;
  s = immutable_db_options_.fs->GetChildren(immutable_db_options_.GetWalDir(),
                                            io_opts, &filenames,
                                            /*IODebugContext*=*/nullptr);
  if (s.IsNotFound()) {
    return Status::InvalidArgument("Failed to open wal_dir",
                                   immutable_db_options_.GetWalDir());
  } else if (!s.ok()) {
    return s;
  }

  // if log_readers_ is non-empty, it means we have applied all logs with log
  // numbers smaller than the smallest log in log_readers_, so there is no
  // need to pass these logs to RecoverLogFiles
  uint64_t log_number_min = 0;
  if (!log_readers_.empty()) {
    log_number_min = log_readers_.begin()->first;
  }
  for (size_t i = 0; i < filenames.size(); i++) {
    uint64_t number;
    FileType type;
    if (ParseFileName(filenames[i], &number, &type) && type == kWalFile &&
        number >= log_number_min) {
      logs->push_back(number);
    }
  }
  // Recover logs in the order that they were generated
  if (!logs->empty()) {
    std::sort(logs->begin(), logs->end());
  }
  return s;
}

Status DBImplSecondary::GetNewestWalEnd(std::pair<uint64_t, uint64_t>* end) {
  const std::string& wal_dir = immutable_db_options_.GetWalDir();
  Status s;
  do {
    std::vector<std::string> filenames;
    s = fs_->GetChildren(wal_dir, IOOptions(), &filenames, nullptr);
    if (!s.ok()) return s;
    *end = {0, 0};
    for (const auto& filename : filenames) {
      uint64_t number;
      FileType type;
      if (ParseFileName(filename, &number, &type) && type == kWalFile) {
        end->first = std::max(end->first, number);
      }
    }
    if (end->first == 0) return s;
    s = fs_->GetFileSize(LogFileName(wal_dir, end->first), IOOptions(), &end->second, nullptr);
  } while (s.IsPathNotFound());  // purged since listed, so there is a newer one
  return s;
}

Status DBImplSecondary::GetManifestEnd(std::pair<uint64_t, uint64_t>* end) {
  Status s;
  do {
    std::string path;
    s = VersionSet::GetCurrentManifestPath(dbname_, fs_.get(), &path, &end->first);
    if (!s.ok()) return s;
    s = fs_->GetFileSize(path, IOOptions(), &end->second, nullptr);
  } while (s.IsPathNotFound());  // switched since CURRENT was read
  return s;
}

bool DBImplSecondary::ReadWalRecord(LogReaderContainer* container, Slice* record,
                                    std::string* scratch) {
  if (container->has_pending_record_) {
    container->has_pending_record_ = false;
    scratch->swap(container->pending_record_);
    *record = *scratch;
    return true;
  }
  // The primary is live: stop at an incomplete trailing record instead of
  // treating it as corruption. Checksum errors are still reported.
  return container->reader_->ReadRecord(record, scratch, WALRecoveryMode::kTolerateCorruptedTailRecords);
}

Status DBImplSecondary::OpenLogReader(uint64_t log_number,
                                      std::unique_ptr<LogReaderContainer>* container) {
  // TODO: min_log_number_to_keep_2pc check needed?
  // Open the log file
  std::string fname =
      LogFileName(immutable_db_options_.GetWalDir(), log_number);
  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Recovering log #%" PRIu64 " mode %d", log_number,
                 static_cast<int>(immutable_db_options_.wal_recovery_mode));

  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    Status status = fs_->NewSequentialFile(
        fname, fs_->OptimizeForLogRead(file_options_), &file, nullptr);
    if (!status.ok()) {
      return status;
    }
    file_reader.reset(new SequentialFileReader(
        std::move(file), fname, immutable_db_options_.log_readahead_size,
        io_tracer_));
  }

  bool wal_memtable_format = immutable_db_options_.memtable_as_log_index;
  if (immutable_db_options_.check_wal_format) {
    if (IOStatus ios = log::Reader::IsMemTableAsLogIndexFile
                 (*fs_, fname, &wal_memtable_format); !ios.ok()) {
      auto info_log = immutable_db_options_.info_log.get();
      ROCKS_LOG_WARN(info_log, "%s: %s", fname.c_str(), *ios.ToSSO());
      return Status(ios);
    }
  }

  // Create the log reader.
  auto result = std::make_unique<LogReaderContainer>(
      env_, immutable_db_options_.info_log, fname,
      std::move(file_reader), log_number);
  if (wal_memtable_format) {
    // will tailing log Reader, so must preserve mmap size
    auto mmap_size = GetMaxTotalWalSize() + 8*1024*1024;
    if (mmap_size > (1ull << 40)) {
      mmap_size = 32ull << 30; // 32G
    }
    auto [fmap, ios] = ReadonlyFileMmap::New(*fs_, log_number, fname, mmap_size);
    if (!ios.ok()) {
      return Status(ios);
    }
    fmap->tail_pos = std::make_shared<uint64_t>(0);
    result->fmap_ = fmap;
    result->reader_->InitSetMemTableAsLogIndex(*fs_);
  }
  *container = std::move(result);
  return Status::OK();
}

Status DBImplSecondary::MaybeInitLogReader(
    uint64_t log_number, log::FragmentBufferedReader** log_reader) {
  auto iter = log_readers_.find(log_number);
  // make sure the log file is still present
  if (iter == log_readers_.end() ||
      iter->second->reader_->GetLogNumber() != log_number) {
    // delete the obsolete log reader if log number mismatch
    if (iter != log_readers_.end()) {
      log_readers_.erase(iter);
    }
    // initialize log reader from log_number
    std::unique_ptr<LogReaderContainer> container;
    Status status = OpenLogReader(log_number, &container);
    if (!status.ok()) {
      *log_reader = nullptr;
      return status;
    }
    iter = log_readers_.emplace(log_number, std::move(container)).first;
  }
  *log_reader = iter->second->reader_;
  return Status::OK();
}

// After manifest recovery, replay WALs and refresh log_readers_ if necessary
// REQUIRES: log_numbers are sorted in ascending order
Status DBImplSecondary::RecoverLogFiles(
    const std::vector<uint64_t>& log_numbers, SequenceNumber* next_sequence,
    std::unordered_set<ColumnFamilyData*>* cfds_changed,
    JobContext* job_context) {
  assert(nullptr != cfds_changed);
  assert(nullptr != job_context);
  mutex_.AssertHeld();
  Status status;
  for (auto log_number : log_numbers) {
    log::FragmentBufferedReader* reader = nullptr;
    status = MaybeInitLogReader(log_number, &reader);
    if (!status.ok()) {
      return status;
    }
    assert(reader != nullptr);
  }

  const UnorderedMap<uint32_t, size_t>& running_ts_sz =
      versions_->GetRunningColumnFamiliesTimestampSize();
  for (auto log_number : log_numbers) {
    auto it = log_readers_.find(log_number);
    assert(it != log_readers_.end());
    log::FragmentBufferedReader* reader = it->second->reader_;
    Status* wal_read_status = it->second->status_;
    assert(wal_read_status);
    // Manually update the file number allocation counter in VersionSet.
    versions_->MarkFileNumberUsed(log_number);

    // Determine if we should tolerate incomplete records at the tail end of the
    // Read all the records and add to a memtable
    std::string scratch;
    Slice record;
    WriteBatch batch;

    uint64_t* tail_pos = nullptr;
    if (auto fmap = it->second->fmap_) {
      batch.SetWAL({fmap, log_number, 0});
      tail_pos = fmap->tail_pos.get();
      assert(tail_pos != nullptr);
    }
    while (ReadWalRecord(it->second.get(), &record, &scratch) &&
           wal_read_status->ok() && status.ok()) {
      if (record.size() < WriteBatchInternal::kHeader) {
        reader->GetReporter()->Corruption(
            record.size(), Status::Corruption("log record too small"));
        continue;
      }
      status = WriteBatchInternal::SetContents(&batch, record);
      if (!status.ok()) {
        break;
      }
      const UnorderedMap<uint32_t, size_t>& record_ts_sz =
          reader->GetRecordedTimestampSize();
      status = HandleWriteBatchTimestampSizeDifference(
          &batch, running_ts_sz, record_ts_sz,
          TimestampSizeConsistencyMode::kVerifyConsistency);
      if (!status.ok()) {
        break;
      }
      SequenceNumber seq_of_batch = WriteBatchInternal::Sequence(&batch);
      std::vector<uint32_t> column_family_ids;
      status = CollectColumnFamilyIdsFromWriteBatch(batch, &column_family_ids);
      if (status.ok()) {
        for (const auto id : column_family_ids) {
          ColumnFamilyData* cfd =
              versions_->GetColumnFamilySet()->GetColumnFamily(id);
          if (cfd == nullptr) {
            continue;
          }
          cfds_changed->insert(cfd);
          const std::vector<FileMetaData*>& l0_files =
              cfd->current()->storage_info()->LevelFiles(0);
          SequenceNumber seq =
              l0_files.empty() ? 0 : l0_files.back()->fd.largest_seqno;
          // If the write batch's sequence number is smaller than the last
          // sequence number of the largest sequence persisted for this column
          // family, then its data must reside in an SST that has already been
          // added in the prior MANIFEST replay.
          if (seq_of_batch <= seq) {
            continue;
          }
          auto curr_log_num = std::numeric_limits<uint64_t>::max();
          if (cfd_to_current_log_.count(cfd) > 0) {
            curr_log_num = cfd_to_current_log_[cfd];
          }
          // If the active memtable contains records added by replaying an
          // earlier WAL, then we need to seal the memtable, add it to the
          // immutable memtable list and create a new active memtable.
          if (!cfd->mem()->IsEmpty() &&
              (curr_log_num == std::numeric_limits<uint64_t>::max() ||
               curr_log_num != log_number)) {
            const MutableCFOptions mutable_cf_options =
                *cfd->GetLatestMutableCFOptions();
            MemTable* new_mem =
                cfd->ConstructNewMemtable(mutable_cf_options, seq_of_batch);
            cfd->mem()->SetNextLogNumber(log_number);
            cfd->mem()->ConstructFragmentedRangeTombstones();
            cfd->imm()->Add(cfd->mem(), &job_context->memtables_to_free);
            new_mem->Ref();
            cfd->SetMemtable(new_mem);
          }
        }
        if (tail_pos) {
          batch.SetOffsetOfWAL(reader->LastRecordOffset());
          *tail_pos = reader->LastRecordEnd();
        }
        bool has_valid_writes = false;
        status = WriteBatchInternal::InsertInto(
            &batch, column_family_memtables_.get(),
            nullptr /* flush_scheduler */, nullptr /* trim_history_scheduler*/,
            true, log_number, this, false /* concurrent_memtable_writes */,
            next_sequence, &has_valid_writes, seq_per_batch_, batch_per_txn_);
      }
      // If column family was not found, it might mean that the WAL write
      // batch references to the column family that was dropped after the
      // insert. We don't want to fail the whole write batch in that case --
      // we just ignore the update.
      // That's why we set ignore missing column families to true
      // passing null flush_scheduler will disable memtable flushing which is
      // needed for secondary instances
      if (status.ok()) {
        for (const auto id : column_family_ids) {
          ColumnFamilyData* cfd =
              versions_->GetColumnFamilySet()->GetColumnFamily(id);
          if (cfd == nullptr) {
            continue;
          }
          auto [iter, success] = cfd_to_current_log_.emplace(cfd, log_number);
          if (!success && log_number > iter->second) {
            iter->second = log_number;
          }
        }
        auto last_sequence = *next_sequence - 1;
        if ((*next_sequence != kMaxSequenceNumber) &&
            (versions_->LastSequence() <= last_sequence)) {
          versions_->SetLastAllocatedSequence(last_sequence);
          versions_->SetLastPublishedSequence(last_sequence);
          versions_->SetLastSequence(last_sequence);
        }
      } else {
        // We are treating this as a failure while reading since we read valid
        // blocks that do not form coherent data
        reader->GetReporter()->Corruption(record.size(), status);
      }
    }
    if (status.ok() && !wal_read_status->ok()) {
      status = *wal_read_status;
    }
    if (!status.ok()) {
      return status;
    }
  }
  // remove logreaders from map after successfully recovering the WAL
  if (log_readers_.size() > 1) {
    auto erase_iter = log_readers_.begin();
    std::advance(erase_iter, log_readers_.size() - 1);
    log_readers_.erase(log_readers_.begin(), erase_iter);
  }
  return status;
}

#if defined(ROCKSDB_UNIT_TEST)
Status DBImplSecondary::GetImpl(const ReadOptions& read_options,
                                const Slice& key,
                                GetImplOptions& get_impl_options) {
  assert(get_impl_options.value != nullptr ||
         get_impl_options.columns != nullptr);
  assert(get_impl_options.column_family);

  Status s;

  if (read_options.timestamp) {
    s = FailIfTsMismatchCf(get_impl_options.column_family,
                           *(read_options.timestamp));
    if (!s.ok()) {
      return s;
    }
  } else {
    s = FailIfCfHasTs(get_impl_options.column_family);
    if (!s.ok()) {
      return s;
    }
  }

  // Clear the timestamps for returning results so that we can distinguish
  // between tombstone or key that has never been written
  if (get_impl_options.timestamp) {
    get_impl_options.timestamp->clear();
  }

  PERF_CPU_TIMER_GUARD(get_cpu_nanos, immutable_db_options_.clock);
  StopWatch sw(immutable_db_options_.clock, stats_, DB_GET);
  PERF_TIMER_GUARD(get_snapshot_time);

  const Comparator* ucmp = get_impl_options.column_family->GetComparator();
  assert(ucmp);
  std::string* ts =
      ucmp->timestamp_size() > 0 ? get_impl_options.timestamp : nullptr;
  SequenceNumber snapshot = versions_->LastSequence();
  GetWithTimestampReadCallback read_cb(snapshot);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      get_impl_options.column_family);
  auto cfd = cfh->cfd();
  if (tracer_) {
    InstrumentedMutexLock lock(&trace_mutex_);
    if (tracer_) {
      tracer_->Get(get_impl_options.column_family, key);
    }
  }

  // Acquire SuperVersion
  SuperVersion* super_version = GetAndRefSuperVersion(cfd, &read_options);
  if (read_options.timestamp && read_options.timestamp->size() > 0) {
    s = FailIfReadCollapsedHistory(cfd, super_version,
                                   *(read_options.timestamp));
    if (!s.ok()) {
      if (!read_options.internal_is_in_pinning_section)
        ReturnAndCleanupSuperVersion(cfd, super_version);
      return s;
    }
  }
  MergeContext merge_context;
  SequenceNumber max_covering_tombstone_seq = 0;
#if defined(TOPLINGDB_WITH_TIMESTAMP)
  LookupKey lkey(key, snapshot, read_options.timestamp);
#else
  ParsedInternalKey lkey(key, snapshot, kValueTypeForSeek);
#endif
  PERF_TIMER_STOP(get_snapshot_time);
  bool done = false;

  // Look up starts here
  if (super_version->mem->Get(
          lkey,
          get_impl_options.value,
          get_impl_options.columns, ts, &s, &merge_context,
          &max_covering_tombstone_seq, read_options,
          false /* immutable_memtable */, &read_cb)) {
    done = true;
    RecordTick(stats_, MEMTABLE_HIT);
  } else if ((s.ok() || s.IsMergeInProgress()) &&
             super_version->imm->Get(
                 lkey,
                 get_impl_options.value,
                 get_impl_options.columns, ts, &s, &merge_context,
                 &max_covering_tombstone_seq, read_options, &read_cb)) {
    done = true;
    RecordTick(stats_, MEMTABLE_HIT);
  }
  if (!done && !s.ok() && !s.IsMergeInProgress()) {
    if (!read_options.internal_is_in_pinning_section)
      ReturnAndCleanupSuperVersion(cfd, super_version);
    return s;
  }
  if (!done) {
    PERF_TIMER_GUARD(get_from_output_files_time);
    PinnedIteratorsManager pinned_iters_mgr;
    super_version->current->Get(
        read_options, lkey, get_impl_options.value, get_impl_options.columns,
        ts, &s, &merge_context, &max_covering_tombstone_seq, &pinned_iters_mgr,
        /*value_found*/ nullptr,
        /*key_exists*/ nullptr, /*seq*/ nullptr, &read_cb, /*is_blob*/ nullptr,
        /*do_merge*/ true);
    RecordTick(stats_, MEMTABLE_MISS);
  }
  {
    PERF_TIMER_GUARD(get_post_process_time);
    if (!read_options.internal_is_in_pinning_section)
      ReturnAndCleanupSuperVersion(cfd, super_version);
    RecordTick(stats_, NUMBER_KEYS_READ);
    size_t size = 0;
    if (get_impl_options.value) {
      size = get_impl_options.value->size();
    } else if (get_impl_options.columns) {
      size = get_impl_options.columns->serialized_size();
    }
    RecordTick(stats_, BYTES_READ, size);
    RecordTimeToHistogram(stats_, BYTES_PER_READ, size);
    PERF_COUNTER_ADD(get_read_bytes, size);
  }
  return s;
}

Iterator* DBImplSecondary::NewIterator(const ReadOptions& _read_options,
                                       ColumnFamilyHandle* column_family) {
#if defined(TOPLINGDB_COPY_READ_OPTIONS_FOR_IO_ACTIVITY)
  if (_read_options.io_activity != Env::IOActivity::kUnknown &&
      _read_options.io_activity != Env::IOActivity::kDBIterator) {
    return NewErrorIterator(Status::InvalidArgument(
        "Can only call NewIterator with `ReadOptions::io_activity` is "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kDBIterator`"));
  }
  ReadOptions read_options(_read_options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kDBIterator;
  }
#else
  _read_options.io_activity = Env::IOActivity::kDBIterator;
  const ReadOptions& read_options(_read_options);
#endif
  if (read_options.managed) {
    return NewErrorIterator(
        Status::NotSupported("Managed iterator is not supported anymore."));
  }
  if (read_options.read_tier == kPersistedTier) {
    return NewErrorIterator(Status::NotSupported(
        "ReadTier::kPersistedData is not yet supported in iterators."));
  }

  assert(column_family);
  if (read_options.timestamp) {
    const Status s =
        FailIfTsMismatchCf(column_family, *(read_options.timestamp));
    if (!s.ok()) {
      return NewErrorIterator(s);
    }
  } else {
    const Status s = FailIfCfHasTs(column_family);
    if (!s.ok()) {
      return NewErrorIterator(s);
    }
  }

  Iterator* result = nullptr;
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();
  ReadCallback* read_callback = nullptr;  // No read callback provided.
  if (read_options.tailing) {
    return NewErrorIterator(Status::NotSupported(
        "tailing iterator not supported in secondary mode"));
  } else if (read_options.snapshot != nullptr) {
   #if defined(ROCKSDB_UNIT_TEST)
    // TODO (yanqin) support snapshot.
    return NewErrorIterator(
        Status::NotSupported("snapshot not supported in secondary mode"));
   #else
    // I dont know why does not support iterator, I just add snapshot
    // read stupidly
    SequenceNumber snapshot(read_options.snapshot->GetSequenceNumber());
    result = NewIteratorImpl(read_options, cfd, snapshot, read_callback);
   #endif
  } else {
    SequenceNumber snapshot(kMaxSequenceNumber);
    SuperVersion* sv = cfd->GetReferencedSuperVersion(this);
    if (read_options.timestamp && read_options.timestamp->size() > 0) {
      const Status s =
          FailIfReadCollapsedHistory(cfd, sv, *(read_options.timestamp));
      if (!s.ok()) {
        CleanupSuperVersion(sv);
        return NewErrorIterator(s);
      }
    }
    result = NewIteratorImpl(read_options, cfd, sv, snapshot, read_callback);
  }
  return result;
}

ArenaWrappedDBIter* DBImplSecondary::NewIteratorImpl(
    const ReadOptions& read_options, ColumnFamilyData* cfd,
    SuperVersion* super_version, SequenceNumber snapshot,
    ReadCallback* read_callback, bool expose_blob_index, bool allow_refresh) {
  assert(nullptr != cfd);
  assert(snapshot == kMaxSequenceNumber);
  snapshot = versions_->LastSequence();
  assert(snapshot != kMaxSequenceNumber);
  auto db_iter = NewArenaWrappedDbIterator(
      read_options, super_version, snapshot, read_callback, this,
      expose_blob_index, allow_refresh);
  auto internal_iter = NewInternalIterator(
      db_iter->GetReadOptions(), cfd, super_version, db_iter->GetArena(),
      snapshot, /* allow_unprepared_value */ true, db_iter);
  db_iter->SetIterUnderDBIter(internal_iter);
  return db_iter;
}

Status DBImplSecondary::NewIterators(
    const ReadOptions& _read_options,
    const std::vector<ColumnFamilyHandle*>& column_families,
    std::vector<Iterator*>* iterators) {
#if defined(TOPLINGDB_COPY_READ_OPTIONS_FOR_IO_ACTIVITY)
  if (_read_options.io_activity != Env::IOActivity::kUnknown &&
      _read_options.io_activity != Env::IOActivity::kDBIterator) {
    return Status::InvalidArgument(
        "Can only call NewIterators with `ReadOptions::io_activity` is "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kDBIterator`");
  }
  ReadOptions read_options(_read_options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kDBIterator;
  }
#else
  _read_options.io_activity = Env::IOActivity::kDBIterator;
  const ReadOptions& read_options(_read_options);
#endif
  if (read_options.managed) {
    return Status::NotSupported("Managed iterator is not supported anymore.");
  }
  if (read_options.read_tier == kPersistedTier) {
    return Status::NotSupported(
        "ReadTier::kPersistedData is not yet supported in iterators.");
  }
  ReadCallback* read_callback = nullptr;  // No read callback provided.
  if (iterators == nullptr) {
    return Status::InvalidArgument("iterators not allowed to be nullptr");
  }

  if (read_options.timestamp) {
    for (auto* cf : column_families) {
      assert(cf);
      const Status s = FailIfTsMismatchCf(cf, *(read_options.timestamp));
      if (!s.ok()) {
        return s;
      }
    }
  } else {
    for (auto* cf : column_families) {
      assert(cf);
      const Status s = FailIfCfHasTs(cf);
      if (!s.ok()) {
        return s;
      }
    }
  }
  iterators->clear();
  iterators->reserve(column_families.size());
  if (read_options.tailing) {
    return Status::NotSupported(
        "tailing iterator not supported in secondary mode");
  } else if (read_options.snapshot != nullptr) {
    // TODO (yanqin) support snapshot.
    return Status::NotSupported("snapshot not supported in secondary mode");
  } else {
    SequenceNumber read_seq(kMaxSequenceNumber);
    autovector<std::tuple<ColumnFamilyData*, SuperVersion*>> cfd_to_sv;
    const bool check_read_ts =
        read_options.timestamp && read_options.timestamp->size() > 0;
    for (auto cfh : column_families) {
      ColumnFamilyData* cfd = static_cast<ColumnFamilyHandleImpl*>(cfh)->cfd();
      SuperVersion* sv = cfd->GetReferencedSuperVersion(this);
      cfd_to_sv.emplace_back(cfd, sv);
      if (check_read_ts) {
        const Status s =
            FailIfReadCollapsedHistory(cfd, sv, *(read_options.timestamp));
        if (!s.ok()) {
          for (auto prev_entry : cfd_to_sv) {
            CleanupSuperVersion(std::get<1>(prev_entry));
          }
          return s;
        }
      }
    }
    assert(cfd_to_sv.size() == column_families.size());
    for (auto [cfd, sv] : cfd_to_sv) {
      iterators->push_back(
          NewIteratorImpl(read_options, cfd, sv, read_seq, read_callback));
    }
  }
  return Status::OK();
}
#endif // ROCKSDB_UNIT_TEST

Status DBImplSecondary::CheckConsistency() {
  mutex_.AssertHeld();
  Status s = DBImpl::CheckConsistency();
  // If DBImpl::CheckConsistency() which is stricter returns success, then we
  // do not need to give a second chance.
  if (s.ok()) {
    return s;
  }
  // It's possible that DBImpl::CheckConssitency() can fail because the primary
  // may have removed certain files, causing the GetFileSize(name) call to
  // fail and returning a PathNotFound. In this case, we take a best-effort
  // approach and just proceed.
  TEST_SYNC_POINT_CALLBACK(
      "DBImplSecondary::CheckConsistency:AfterFirstAttempt", &s);

  if (immutable_db_options_.skip_checking_sst_file_sizes_on_db_open) {
    return Status::OK();
  }

  std::vector<LiveFileMetaData> metadata;
  versions_->GetLiveFilesMetaData(&metadata);

  std::string corruption_messages;
  for (const auto& md : metadata) {
    // md.name has a leading "/".
    std::string file_path = md.db_path + md.name;

    uint64_t fsize = 0;
    s = env_->GetFileSize(file_path, &fsize);
#ifdef ROCKSDB_SUPPORT_LEVELDB_FILE_LDB
    if (!s.ok() &&
        (env_->GetFileSize(Rocks2LevelTableFileName(file_path), &fsize).ok() ||
         s.IsPathNotFound())) {
      s = Status::OK();
    }
#else
    if (s.IsPathNotFound()) {
      s = Status::OK();
    }
#endif // ROCKSDB_SUPPORT_LEVELDB_FILE_LDB
    if (!s.ok()) {
      corruption_messages +=
          "Can't access " + md.name + ": " + s.ToString() + "\n";
    }
  }
  return corruption_messages.empty() ? Status::OK()
                                     : Status::Corruption(corruption_messages);
}

void DBImplSecondary::RemoveFlushedMemTables(ColumnFamilyData* cfd,
                                             autovector<MemTable*>* to_free) {
  mutex_.AssertHeld();
  const uint64_t log_number = cfd->GetLogNumber();
  MemTable* mem = cfd->mem();
  auto iter = cfd_to_current_log_.find(cfd);
  if (iter != cfd_to_current_log_.end() && iter->second < log_number && !mem->IsEmpty()) {
    MemTable* new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                                  mem->GetEarliestSequenceNumber());
    mem->SetNextLogNumber(log_number);
    mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(mem, to_free);
    new_mem->Ref();
    cfd->SetMemtable(new_mem);
  }
  cfd->imm()->RemoveOldMemTables(log_number, to_free);
}

Status DBImplSecondary::TryCatchUpWithPrimary() {
  assert(versions_.get() != nullptr);
  assert(manifest_reader_.get() != nullptr);
  {
    // KeepCatchUpWithPrimary() uses the readers without mutex_.
    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    if (catch_up_state_.load(std::memory_order_acquire) != CatchUpState::kIdle) {
      return Status::Busy("KeepCatchUpWithPrimary() is running");
    }
    ++try_catch_up_running_;
  }
  ROCKSDB_SCOPE_EXIT(
    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    --try_catch_up_running_;
  );
  Status s;
  // read the manifest and apply new changes to the secondary instance
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  JobContext job_context(0, true /*create_superversion*/);
  {
    InstrumentedMutexLock lock_guard(&mutex_);
    auto* reactive_vs = static_cast_with_check<ReactiveVersionSet>(versions_.get());
    if (!pending_manifest_edits_.empty()) {
      ManifestTailer* manifest_tailer = reactive_vs->manifest_tailer();
      s = manifest_tailer->ApplyEdits(pending_manifest_edits_, &cfds_changed, manifest_reader_.get());
      if (!s.ok()) return s;
      pending_manifest_edits_.clear();
      // Let ReadAndApply() add to them, or remove those it drops.
      manifest_tailer->GetUpdatedColumnFamilies().swap(cfds_changed);
    }
    s = reactive_vs->ReadAndApply(&mutex_, &manifest_reader_,
                                  manifest_reader_status_.get(), &cfds_changed);

    ROCKS_LOG_DEBUG(immutable_db_options_.info_log, "Last sequence is %" PRIu64,
                   static_cast<uint64_t>(versions_->LastSequence()));
    for (ColumnFamilyData* cfd : cfds_changed) {
      if (cfd->IsDropped()) {
        ROCKS_LOG_DEBUG(immutable_db_options_.info_log, "[%s] is dropped\n",
                        cfd->GetName().c_str());
        continue;
      }
      VersionStorageInfo::LevelSummaryStorage tmp;
      ROCKS_LOG_DEBUG(immutable_db_options_.info_log,
                      "[%s] Level summary: %s\n", cfd->GetName().c_str(),
                      cfd->current()->storage_info()->LevelSummary(&tmp));
    }

    // list wal_dir to discover new WALs and apply new changes to the secondary
    // instance
    if (s.ok()) {
      s = FindAndRecoverLogFiles(&cfds_changed, &job_context);
    }
    if (s.IsPathNotFound()) {
      ROCKS_LOG_INFO(
          immutable_db_options_.info_log,
          "Secondary tries to read WAL, but WAL file(s) have already "
          "been purged by primary.");
      s = Status::OK();
    }
    if (s.ok()) {
      for (auto cfd : cfds_changed) {
        RemoveFlushedMemTables(cfd, &job_context.memtables_to_free);
        auto& sv_context = job_context.superversion_contexts.back();
        cfd->InstallSuperVersion(&sv_context, &mutex_);
        sv_context.NewSuperVersion();
      }
    }
  }
  job_context.Clean();

  // Cleanup unused, obsolete files.
  JobContext purge_files_job_context(0);
  {
    InstrumentedMutexLock lock_guard(&mutex_);
    // Currently, secondary instance does not own the database files, thus it
    // is unnecessary for the secondary to force full scan.
    FindObsoleteFiles(&purge_files_job_context, /*force=*/false);
  }
  if (purge_files_job_context.HaveSomethingToDelete()) {
    PurgeObsoleteFiles(purge_files_job_context);
  }
  purge_files_job_context.Clean();
  return s;
}

// Tailing-fuse: continuous catch-up, only returns on error or shutdown.
//
// Background
// ----------
// RocksDB's TryCatchUpWithPrimary() periodically polls the primary's WAL
// and MANIFEST.  The classic pattern is: read WAL → EOF → sleep → retry.
// This forces a trade-off between CPU consumption and replication lag.
//
// A Chinese-language article, "四两拨千斤：微秒延迟的消息队列：用 fuse 实现"
// (https://zhuanlan.zhihu.com/p/980873076), describes an alternative:
// mount the WAL (and optionally the MANIFEST) on a custom FUSE filesystem
// ("tailing-fuse") whose read(2) blocks at EOF on files that are still
// open for writing.  When the primary instance appends data, the blocked
// reader is woken immediately — polling becomes "push from the filesystem"
// with microsecond overhead.
//
// The tailing-fuse implementation:
//   https://github.com/rockeet/libfuse/tree/passthrough-tailing-read-better-log
//
// The problem with TryCatchUpWithPrimary on tailing-fuse
// -------------------------------------------------------
// The vanilla method serialises:
//   1. ReadAndApply(MANIFEST)  – read and apply all new version edits
//   2. FindAndRecoverLogFiles  – discover and replay new WALs
//   3. cleanup, return         – caller sleeps and loops
//
// On a tailing-fuse mount step 1 never returns because ReadRecord inside
// the MANIFEST reader blocks at EOF.  WAL processing is starved forever.
// Putting MANIFEST and WAL reads in the same interleaved loop doesn't
// help either — whichever stream is read first may block and starve the
// other.
//
// Solution: two independent reader threads
// -----------------------------------------
// Each of the two threads runs its own "read one record → lock → apply →
// unlock" cycle.  All file I/O, including opening new SSTs, WALs and
// MANIFESTs, happens outside the secondary mutex, so a blocking I/O on one
// stream never prevents the other stream or user reads from making progress.
//
// manifest_reader_ is replaced only by the MANIFEST thread and log_readers_ is
// changed only by the WAL thread, both under mutex_.  The owning thread may
// therefore read its own member without mutex_.
//
// Execution flow (tailing-fuse):
//
//   MANIFEST thread                      WAL thread
//   ┌──────────────────┐                ┌──────────────────┐
//   │ Check CURRENT    │                │ PickReader       │ ← oldest WAL reader
//   │ ReadRecord       │ ← blocks at    │ ReadRecord       │ ← blocks at
//   │                  │   MANIFEST EOF │                  │   WAL EOF
//   │ PrepareFiles     │ ← opens SSTs   │                  │
//   │ WaitForWal       │ ← if ahead     │                  │
//   │                  │                │ WaitForManifest  │ ← if a gap
//   │ Lock mutex_      │                │ Lock mutex_      │
//   │ ApplyEdits       │                │ InsertInto       │
//   │ InstallSuperVer  │                │ Update seqnum    │
//   │ Unlock mutex_    │                │ InstallSuperVer  │
//   └──────────────────┘                └──────────────────┘
//
// The WAL thread does not depend on MANIFEST results before replaying
// records.  The MANIFEST thread must not publish a sequence number ahead of
// the WAL thread: readers at that sequence would see later WAL records appear
// one by one, i.e. a part of a write batch.  Edits carry the largest sequence
// number of their files, so:
//   - if it is published already, apply the edits at once;
//   - otherwise wait until the WAL thread publishes it, or passes the end that
//     the newest WAL had after the edits were read.  The latter also covers
//     sequence numbers that never appear in a WAL, e.g. of an ingested file.
// Likewise, the WAL thread must not publish a sequence number ahead of data that
// it will never read, i.e. of WALs that the primary has purged, or of ingested
// files.  Such data shows up as a gap before the sequence number of the next
// record.  It is in the MANIFEST already, so wait until the MANIFEST thread has
// filled the gap, or passes the end that the MANIFEST had after the gap was
// found.  The two never wait for each other forever: of the MANIFEST record and
// the WAL record being held back, the one with the smaller sequence goes first.
//
// When the primary switches to a new WAL (closing the old one), the
// tailing-fuse read on the old WAL unblocks and returns EOF.  The WAL
// thread then calls FindNewLogNumbers, discovers the new WAL, opens a
// reader for it, and continues tailing.
//
// Exit
// ----
// The function returns when shutting_down_ is set (via DB::Close), when
// StopCatchUpWithPrimary() is called, or when an I/O / decoding error occurs.
void DBImplSecondary::KeepCatchUpWithPrimary() {
  {
    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    if (catch_up_closing_ || try_catch_up_running_ > 0 ||
        catch_up_state_.load(std::memory_order_acquire) !=
            CatchUpState::kIdle) {
      return;
    }
    catch_up_state_.store(CatchUpState::kRunning, std::memory_order_release);
  }

  std::atomic<bool> tailing_error{false};
  Status tailing_status;
  std::mutex error_mtx;
  std::atomic<int> workers_running{2};

  auto stop_requested = [&]() {
    return catch_up_state_.load(std::memory_order_acquire) !=
               CatchUpState::kRunning ||
           shutting_down_.load(std::memory_order_acquire) ||
           tailing_error.load(std::memory_order_acquire);
  };

  auto set_tailing_error = [&](const Status& s) {
    {
      std::lock_guard<std::mutex> l(error_mtx);
      if (tailing_error.load(std::memory_order_relaxed)) {
        return;
      }
      tailing_status = s;
      tailing_error.store(true, std::memory_order_release);
    }
    while (workers_running.load(std::memory_order_acquire) > 1) {
      DisableBlockingRead();
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  };

  // Mirrors the cleanup tail of TryCatchUpWithPrimary().
  auto purge_obsolete_files = [&]() {
    JobContext job_context(0);
    {
      InstrumentedMutexLock lock_guard(&mutex_);
      if (!stop_requested()) {
        FindObsoleteFiles(&job_context, /*force=*/false, /*no_full_scan=*/true);
      }
    }
    if (job_context.HaveSomethingToDelete()) {
      PurgeObsoleteFiles(job_context);
    }
    job_context.Clean();
  };

  // How far the WAL thread is: a WAL number and the offset up to which its
  // records are applied. Protected by mutex_.
  std::pair<uint64_t, uint64_t> wal_position{0, 0};
  // The same for the MANIFEST thread.
  std::pair<uint64_t, uint64_t> manifest_position{0, 0};
  // The sequence number that a thread holds back while it waits for the other
  // one, 0 if it does not wait. Protected by mutex_.
  SequenceNumber manifest_waiting_seq = 0;
  SequenceNumber wal_waiting_seq = 0;

  // Called only by the WAL thread, with mutex_ held.
  auto set_wal_position = [&](uint64_t log_number, uint64_t offset) {
    wal_position = {log_number, offset};
    if (manifest_waiting_seq) bg_cv_.SignalAll();
  };

  // Called only by the MANIFEST thread, without mutex_. *caught_up is false if
  // it returns because of a stop.
  auto wait_for_wal = [&](const std::vector<VersionEdit>& edits, bool* caught_up) -> Status {
    SequenceNumber seq = 0;
    for (const auto& edit : edits) {
      if (edit.HasLastSequence()) seq = std::max(seq, edit.GetLastSequence());
    }
    *caught_up = versions_->LastSequence() >= seq;
    if (*caught_up) return Status::OK();
    std::pair<uint64_t, uint64_t> wal_end;
    Status s = GetNewestWalEnd(&wal_end);
    if (!s.ok()) return s;
    TEST_SYNC_POINT("DBImplSecondary::KeepCatchUp:WaitForWal");
    InstrumentedMutexLock lock_guard(&mutex_);
    manifest_waiting_seq = seq;
    bg_cv_.SignalAll();
    while (!(*caught_up = versions_->LastSequence() >= seq || wal_position >= wal_end ||
                          seq < wal_waiting_seq) &&
           !stop_requested()) {
      bg_cv_.Wait();
    }
    manifest_waiting_seq = 0;
    return s;
  };

  // Called only by the WAL thread, without mutex_, before it applies a record
  // that starts at `seq`. *caught_up is false if it returns because of a stop.
  auto wait_for_manifest = [&](SequenceNumber seq, bool* caught_up) -> Status {
    *caught_up = versions_->LastSequence() + 1 >= seq;
    if (*caught_up) return Status::OK();
    std::pair<uint64_t, uint64_t> manifest_end;
    Status s = GetManifestEnd(&manifest_end);
    if (!s.ok()) return s;
    TEST_SYNC_POINT("DBImplSecondary::KeepCatchUp:WaitForManifest");
    InstrumentedMutexLock lock_guard(&mutex_);
    wal_waiting_seq = seq;
    bg_cv_.SignalAll();
    while (!(*caught_up = versions_->LastSequence() + 1 >= seq || manifest_position >= manifest_end ||
                          manifest_waiting_seq >= seq) &&
           !stop_requested()) {
      bg_cv_.Wait();
    }
    wal_waiting_seq = 0;
    return s;
  };

  // Called only by the WAL thread, without mutex_.
  auto discover_new_logs = [&]() -> Status {
    std::vector<uint64_t> new_logs;
    Status s = FindNewLogNumbers(&new_logs);
    if (!s.ok()) return s;
    for (auto new_ln : new_logs) {
      if (log_readers_.count(new_ln)) continue;
      std::unique_ptr<LogReaderContainer> container;
      s = OpenLogReader(new_ln, &container);
      if (s.IsPathNotFound()) {
        s = Status::OK();
        continue;
      }
      if (!s.ok()) return s;
      container->reader_->SetBlockingRead(true);
      InstrumentedMutexLock lock_guard(&mutex_);
      versions_->MarkFileNumberUsed(new_ln);
      log_readers_.emplace(new_ln, std::move(container));
      const auto& [oldest, reader] = *log_readers_.begin();
      set_wal_position(oldest, reader->reader_->LastRecordEnd());
    }
    return s;
  };

  // Called only by the WAL thread, without mutex_.
  auto drop_oldest_wal = [&]() {
    std::unique_ptr<LogReaderContainer> dropped;
    InstrumentedMutexLock lock_guard(&mutex_);
    dropped = std::move(log_readers_.begin()->second);
    const uint64_t dropped_number = log_readers_.begin()->first;
    log_readers_.erase(log_readers_.begin());
    if (log_readers_.empty()) {
      set_wal_position(dropped_number + 1, 0);
    } else {
      const auto& [oldest, reader] = *log_readers_.begin();
      set_wal_position(oldest, reader->reader_->LastRecordEnd());
    }
  };

  // Empty is not an error; the WAL loop keeps waiting.
  auto drop_purged_wal = [&]() -> Status {
    drop_oldest_wal();
    return discover_new_logs();
  };

  auto leave = [&]() {
    DisableBlockingRead();
    if (tailing_error.load(std::memory_order_acquire)) {
      if (tailing_status.IsNotSupported()) {
        ROCKS_LOG_INFO(immutable_db_options_.info_log,
                       "KeepCatchUpWithPrimary exit: %s",
                       tailing_status.ToString().c_str());
      } else {
        ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                        "KeepCatchUpWithPrimary exit error: %s",
                        tailing_status.ToString().c_str());
      }
    }
    TEST_SYNC_POINT("DBImplSecondary::KeepCatchUp:Exit");

    std::lock_guard<std::mutex> lk(catch_up_state_mutex_);
    catch_up_exit_status_ = tailing_status;
    catch_up_state_.store(CatchUpState::kIdle, std::memory_order_release);
    catch_up_state_cv_.notify_all();
  };

  // Only state that is fixed for the whole session is checked here.
  bool start = true;
  {
    InstrumentedMutexLock lock_guard(&mutex_);
    if (shutting_down_.load(std::memory_order_acquire)) {
      start = false;
    } else {
      assert(versions_.get() != nullptr);
      assert(manifest_reader_.get() != nullptr);
      assert(manifest_reader_status_.get() != nullptr);
    }
  }
  if (!start) {
    leave();
    return;
  }
  if (!immutable_db_options_.memtable_as_log_index) {
    tailing_status = Status::NotSupported("tailing catch-up requires memtable_as_log_index");
    tailing_error.store(true, std::memory_order_release);
    leave();
    return;
  }
  // Readahead hides the fd from SetBlockingRead().
  if (immutable_db_options_.log_readahead_size > 0) {
    tailing_status = Status::NotSupported("log_readahead_size must be 0 for tailing catch-up");
    tailing_error.store(true, std::memory_order_release);
    leave();
    return;
  }
  {
    InstrumentedMutexLock lock_guard(&mutex_);
    manifest_reader_->SetBlockingRead(true);
    for (auto& entry : log_readers_) {
      entry.second->reader_->SetBlockingRead(true);
    }
    if (!log_readers_.empty()) {
      const auto& [oldest, reader] = *log_readers_.begin();
      wal_position = {oldest, reader->has_pending_record_ ? reader->reader_->LastRecordOffset()
                                                          : reader->reader_->LastRecordEnd()};
    }
    if (pending_manifest_edits_.empty()) {
      manifest_position = {versions_->manifest_file_number(), manifest_reader_->LastRecordEnd()};
    }
  }
  // --- MANIFEST reader thread ---
  auto manifest_worker = [&]() {
    const auto& log = immutable_db_options_.info_log;
    auto* reactive_vs = static_cast_with_check<ReactiveVersionSet>(versions_.get());
    ManifestTailer* manifest_tailer = reactive_vs->manifest_tailer();
    while (!stop_requested()) {
      std::unique_ptr<log::FragmentBufferedReader> new_reader;
      uint64_t new_manifest_number = 0;
      Status s = reactive_vs->OpenManifestIfSwitched(manifest_reader_->GetReporter(),
                                                     manifest_reader_.get(), &new_reader,
                                                     &new_manifest_number);
      if (s.IsTryAgain()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      if (!s.ok()) {
        set_tailing_error(s);
        break;
      }
      // A new MANIFEST starts with a multi-record snapshot. Its reader does not
      // block yet: read to EOF, then publish the whole snapshot at once.
      auto* reader = new_reader ? new_reader.get() : manifest_reader_.get();
      std::vector<VersionEdit> edits;
      if (!new_reader) edits.swap(pending_manifest_edits_);
      Slice record;
      std::string scratch;
      bool read_ok = edits.empty();
      while (read_ok) {
        read_ok = reader->ReadRecord(&record, &scratch);
        if (!read_ok) {
          TEST_SYNC_POINT_CALLBACK(
              "DBImplSecondary::KeepCatchUp:ManifestReadFailed",
              manifest_reader_status_.get());
        }
        // ReadRecord may report corruption and still return a record.
        s = *manifest_reader_status_;
        if (read_ok && s.ok()) {
          s = edits.emplace_back().DecodeFrom(record);
        }
        if (!new_reader || !s.ok()) break;
      }
      if (!s.ok()) {
        ROCKS_LOG_ERROR(log, "KeepCatchUp manifest read: %s", s.ToString().c_str());
        set_tailing_error(s);
        break;
      }
      if (edits.empty()) {
        {
          InstrumentedMutexLock lock_guard(&mutex_);
          manifest_position = {versions_->manifest_file_number(), reader->GetReadOffset()};
          if (wal_waiting_seq) bg_cv_.SignalAll();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      TEST_SYNC_POINT_CALLBACK("DBImplSecondary::KeepCatchUp:ManifestRecordRead", nullptr);
      // Open the files before waiting, the primary may delete them meanwhile.
      manifest_tailer->PrepareFiles(edits, &mutex_);
      bool caught_up = false;
      s = wait_for_wal(edits, &caught_up);
      if (!caught_up) {
        // Stopped or failed. A new MANIFEST will be opened and read again.
        if (!new_reader) pending_manifest_edits_.swap(edits);
        if (!s.ok()) {
          ROCKS_LOG_ERROR(log, "KeepCatchUp WAL end: %s", s.ToString().c_str());
          set_tailing_error(s);
        }
        break;
      }
      if (new_reader) {
        new_reader->SetBlockingRead(true);
      }

      std::unordered_set<ColumnFamilyData*> m_cfds;
      mutex_.Lock();
      // Only Close() invalidates versions_.
      if (shutting_down_.load(std::memory_order_acquire)) {
        mutex_.Unlock();
        break;
      }
      if (new_reader) {
        // Leaves the old reader in new_reader, to be closed without mutex_.
        reactive_vs->InstallManifest(new_manifest_number, &new_reader, &manifest_reader_);
        pending_manifest_edits_.clear();  // the snapshot includes them
      }
      s = manifest_tailer->ApplyEdits(edits, &m_cfds, manifest_reader_.get());
      if (!s.ok()) {
        mutex_.Unlock();
        ROCKS_LOG_ERROR(log, "KeepCatchUp manifest apply: %s", s.ToString().c_str());
        set_tailing_error(s);
        break;
      }
      manifest_position = {versions_->manifest_file_number(), manifest_reader_->LastRecordEnd()};
      if (wal_waiting_seq) bg_cv_.SignalAll();
      SuperVersionContext sv_context(true);
      autovector<MemTable*> mt_free;
      for (auto cfd : m_cfds) {
        if (cfd->IsDropped()) continue;
        RemoveFlushedMemTables(cfd, &mt_free);
        cfd->InstallSuperVersion(&sv_context, &mutex_);
        sv_context.NewSuperVersion();
      }
      mutex_.Unlock();
      sv_context.Clean();
      for (auto m : mt_free) delete m;
      TEST_SYNC_POINT(
          "DBImplSecondary::KeepCatchUp:ManifestRecordApplied");
      if (stop_requested()) {
        break;
      }
      if (!m_cfds.empty()) {
        purge_obsolete_files();
      }
    }
    workers_running.fetch_sub(1, std::memory_order_acq_rel);
  };

  // --- WAL reader thread ---
  auto wal_worker = [&]() {
    const auto& log = immutable_db_options_.info_log;

    SuperVersionContext sv_context;
    autovector<MemTable*> mt_free;

    // Caller must hold mutex_.
    auto apply_wal_record = [&](LogReaderContainer* wal_container,
                                const Slice& rec) -> Status {
      auto* reader = wal_container->reader_;
      uint64_t cur_log_number = reader->GetLogNumber();
      const auto& running_ts_sz = versions_->GetRunningColumnFamiliesTimestampSize();

      if (rec.size() < WriteBatchInternal::kHeader) {
        reader->GetReporter()->Corruption(
            rec.size(), Status::Corruption("log record too small"));
        return Status::OK();
      }

      WriteBatch batch;
      Status ws = WriteBatchInternal::SetContents(&batch, rec);
      if (!ws.ok()) return ws;

      const UnorderedMap<uint32_t, size_t>& record_ts_sz = reader->GetRecordedTimestampSize();
      ws = HandleWriteBatchTimestampSizeDifference(
          &batch, running_ts_sz, record_ts_sz,
          TimestampSizeConsistencyMode::kVerifyConsistency);
      if (!ws.ok()) return ws;

      SequenceNumber seq_of_batch = WriteBatchInternal::Sequence(&batch);
      std::vector<uint32_t> column_family_ids;
      ws = CollectColumnFamilyIdsFromWriteBatch(batch, &column_family_ids);
      if (!ws.ok()) return ws;

      SequenceNumber next_sequence = seq_of_batch;
      std::unordered_set<ColumnFamilyData*> sv_needed;

      uint64_t* tail_pos = nullptr;
      if (auto fmap = wal_container->fmap_) {
        batch.SetWAL({fmap, cur_log_number, 0});
        tail_pos = fmap->tail_pos.get();
        assert(tail_pos != nullptr);
      }

      for (const auto id : column_family_ids) {
        ColumnFamilyData* cfd =
            versions_->GetColumnFamilySet()->GetColumnFamily(id);
        // Not opened by the secondary, or dropped.
        if (cfd == nullptr) continue;

        const std::vector<FileMetaData*>& l0_files = cfd->current()->storage_info()->LevelFiles(0);
        SequenceNumber seq =
            l0_files.empty() ? 0 : l0_files.back()->fd.largest_seqno;
        if (seq_of_batch <= seq) continue;

        auto cl_it = cfd_to_current_log_.find(cfd);
        uint64_t curr_log_num =
            cl_it != cfd_to_current_log_.end()
                ? cl_it->second
                : std::numeric_limits<uint64_t>::max();

        if (!cfd->mem()->IsEmpty() &&
            (curr_log_num == std::numeric_limits<uint64_t>::max() ||
             curr_log_num != cur_log_number)) {
          const MutableCFOptions mutable_cf_options = *cfd->GetLatestMutableCFOptions();
          MemTable* new_mem = cfd->ConstructNewMemtable(mutable_cf_options, seq_of_batch);
          cfd->mem()->SetNextLogNumber(cur_log_number);
          cfd->mem()->ConstructFragmentedRangeTombstones();
          cfd->imm()->Add(cfd->mem(), &mt_free);
          new_mem->Ref();
          cfd->SetMemtable(new_mem);
          sv_needed.insert(cfd);
        }
      }

      if (tail_pos) {
        batch.SetOffsetOfWAL(reader->LastRecordOffset());
        *tail_pos = reader->LastRecordEnd();
      }

      bool has_valid_writes = false;
      ws = WriteBatchInternal::InsertInto(
          &batch, column_family_memtables_.get(),
          nullptr /* flush_scheduler */,
          nullptr /* trim_history_scheduler */,
          true /* ignore_missing_cf */, cur_log_number, this,
          false /* concurrent_memtable_writes */,
          &next_sequence, &has_valid_writes,
          seq_per_batch_, batch_per_txn_);

      if (ws.ok()) {
        for (const auto id : column_family_ids) {
          ColumnFamilyData* cfd =
              versions_->GetColumnFamilySet()->GetColumnFamily(id);
          if (cfd == nullptr) continue;
          auto [iter, success] = cfd_to_current_log_.emplace(cfd, cur_log_number);
          if (!success && cur_log_number > iter->second) {
            iter->second = cur_log_number;
          }
        }
        auto last_sequence = next_sequence - 1;
        if ((next_sequence != kMaxSequenceNumber) &&
            (versions_->LastSequence() <= last_sequence)) {
          versions_->SetLastAllocatedSequence(last_sequence);
          versions_->SetLastPublishedSequence(last_sequence);
          versions_->SetLastSequence(last_sequence);
        }
      }

      // Make newly sealed memtables visible to concurrent reads.
      for (auto cfd : sv_needed) {
        if (cfd->IsDropped()) continue;
        if (sv_context.new_superversion == nullptr) {
          sv_context.NewSuperVersion();
        }
        cfd->InstallSuperVersion(&sv_context, &mutex_);
      }
      return ws;
    };

    while (!stop_requested()) {
      // Pick the oldest WAL so records are applied in log-number order.
      if (log_readers_.empty()) {
        Status ds = discover_new_logs();
        if (!ds.ok()) {
          ROCKS_LOG_ERROR(log, "KeepCatchUp WAL discover: %s",
                          ds.ToString().c_str());
          set_tailing_error(ds);
          break;
        }
        if (log_readers_.empty()) {
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        continue;
      }
      LogReaderContainer* container = log_readers_.begin()->second.get();
      auto* wal_reader = container->reader_;
      auto* wal_rstatus = container->status_;

      // Read one WAL record (no mutex — may block on tailing-fuse).
      std::string scratch;
      Slice record;
      const bool wal_read_ok = ReadWalRecord(container, &record, &scratch);
      if (!wal_read_ok) {
        TEST_SYNC_POINT_CALLBACK(
            "DBImplSecondary::KeepCatchUp:WALReadFailed", wal_rstatus);
        if (!wal_rstatus->ok()) {
          if (wal_rstatus->IsPathNotFound()) {
            Status ds = drop_purged_wal();
            if (!ds.ok()) {
              ROCKS_LOG_ERROR(log, "KeepCatchUp WAL drop: %s",
                              ds.ToString().c_str());
              set_tailing_error(ds);
              break;
            }
            continue;
          }
          ROCKS_LOG_ERROR(log, "KeepCatchUp WAL read: %s",
                          wal_rstatus->ToString().c_str());
          set_tailing_error(*wal_rstatus);
          break;
        }
        if (stop_requested()) {
          break;
        }
        {
          InstrumentedMutexLock lock_guard(&mutex_);
          set_wal_position(log_readers_.begin()->first, wal_reader->GetReadOffset());
        }
        // Advance to the next already-open WAL before dropping this one.
        if (log_readers_.size() > 1) {
          drop_oldest_wal();
          continue;
        }
        // Look for WALs created since then.
        Status ds = discover_new_logs();
        if (!ds.ok()) {
          ROCKS_LOG_ERROR(log, "KeepCatchUp WAL discover: %s",
                          ds.ToString().c_str());
          set_tailing_error(ds);
          break;
        }
        if (log_readers_.size() == 1) {
          // Back off briefly; reads at EOF do not block here.
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        continue;
      }

      TEST_SYNC_POINT_CALLBACK(
          "DBImplSecondary::KeepCatchUp:WALReadSucceeded", wal_rstatus);
      // Do not apply records from a stream reported corrupt.
      if (!wal_rstatus->ok()) {
        ROCKS_LOG_ERROR(log, "KeepCatchUp WAL read: %s",
                        wal_rstatus->ToString().c_str());
        set_tailing_error(*wal_rstatus);
        break;
      }

      if (record.size() >= WriteBatchInternal::kHeader) {
        bool caught_up = false;
        Status ws = wait_for_manifest(DecodeFixed64(record.data()), &caught_up);
        if (!caught_up) {  // stopped or failed
          container->pending_record_.assign(record.data(), record.size());
          container->has_pending_record_ = true;
          if (!ws.ok()) {
            ROCKS_LOG_ERROR(log, "KeepCatchUp MANIFEST end: %s", ws.ToString().c_str());
            set_tailing_error(ws);
          }
          break;
        }
      }

      mutex_.Lock();
      // Only Close() invalidates versions_.
      if (shutting_down_.load(std::memory_order_acquire)) {
        mutex_.Unlock();
        break;
      }
      Status s = apply_wal_record(container, record);
      if (s.ok()) set_wal_position(log_readers_.begin()->first, wal_reader->LastRecordEnd());
      mutex_.Unlock();
      sv_context.Clean();
      for (auto m : mt_free) delete m;
      mt_free.clear();
      if (!s.ok()) {
        ROCKS_LOG_ERROR(log, "KeepCatchUp WAL apply: %s",
                        s.ToString().c_str());
        set_tailing_error(s);
        break;
      }
      if (!wal_rstatus->ok()) {
        // Surface corruption seen while applying.
        if (wal_rstatus->IsPathNotFound()) {
          Status ds = drop_purged_wal();
          if (!ds.ok()) {
            ROCKS_LOG_ERROR(log, "KeepCatchUp WAL drop: %s",
                            ds.ToString().c_str());
            set_tailing_error(ds);
            break;
          }
          continue;
        }
        ROCKS_LOG_ERROR(log, "KeepCatchUp WAL read: %s",
                        wal_rstatus->ToString().c_str());
        set_tailing_error(*wal_rstatus);
        break;
      }
      TEST_SYNC_POINT("DBImplSecondary::KeepCatchUp:WALRecordApplied");
      if (stop_requested()) {
        break;
      }
    }
    workers_running.fetch_sub(1, std::memory_order_acq_rel);
  };

  std::thread manifest_th;
  std::thread wal_th;
  try {
    manifest_th = std::thread(manifest_worker);
    wal_th = std::thread(wal_worker);
  } catch (const std::exception& e) {
    Status err = Status::Aborted(
        std::string("Cannot start tailing thread: ") + e.what());
    if (manifest_th.joinable()) {
      set_tailing_error(err);
      manifest_th.join();
    } else {
      tailing_status = err;
      tailing_error.store(true, std::memory_order_release);
    }
    leave();
    return;
  }

  manifest_th.join();
  wal_th.join();
  leave();
}

Status DB::OpenAsSecondary(const Options& options, const std::string& dbname,
                           const std::string& secondary_path, DB** dbptr) {
  *dbptr = nullptr;

  DBOptions db_options(options);
  ColumnFamilyOptions cf_options(options);
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.emplace_back(kDefaultColumnFamilyName, cf_options);
  std::vector<ColumnFamilyHandle*> handles;

  Status s = DB::OpenAsSecondary(db_options, dbname, secondary_path,
                                 column_families, &handles, dbptr);
  if (s.ok()) {
    assert(handles.size() == 1);
    delete handles[0];
  }
  return s;
}

Status DB::OpenAsSecondary(
    const DBOptions& db_options, const std::string& dbname,
    const std::string& secondary_path,
    const std::vector<ColumnFamilyDescriptor>& column_families,
    std::vector<ColumnFamilyHandle*>* handles, DB** dbptr) {
  *dbptr = nullptr;

  DBOptions tmp_opts(db_options);
  MaybeOptionsUpdateFrom(&tmp_opts,
      const_cast<std::vector<ColumnFamilyDescriptor>*>(&column_families),
      dbname);
  ROCKSDB_SCOPE_EXIT(MaybeRetainDB(*dbptr, *handles));
  Status s;
  if (nullptr == tmp_opts.info_log) {
    s = CreateLoggerFromOptions(secondary_path, tmp_opts, &tmp_opts.info_log);
    if (!s.ok()) {
      tmp_opts.info_log = nullptr;
      return s;
    }
  }

  assert(tmp_opts.info_log != nullptr);
  if (db_options.max_open_files != -1) {
    std::ostringstream oss;
    oss << "The primary instance may delete all types of files after they "
           "become obsolete. The application can coordinate the primary and "
           "secondary so that primary does not delete/rename files that are "
           "currently being used by the secondary. Alternatively, a custom "
           "Env/FS can be provided such that files become inaccessible only "
           "after all primary and secondaries indicate that they are obsolete "
           "and deleted. If the above two are not possible, you can open the "
           "secondary instance with `max_open_files==-1` so that secondary "
           "will eagerly keep all table files open. Even if a file is deleted, "
           "its content can still be accessed via a prior open file "
           "descriptor. This is a hacky workaround for only table files. If "
           "none of the above is done, then point lookup or "
           "range scan via the secondary instance can result in IOError: file "
           "not found. This can be resolved by retrying "
           "TryCatchUpWithPrimary().";
    ROCKS_LOG_WARN(tmp_opts.info_log, "%s", oss.str().c_str());
  }

  handles->clear();
  DBImplSecondary* impl = new DBImplSecondary(tmp_opts, dbname, secondary_path);
  impl->versions_.reset(new ReactiveVersionSet(
      dbname, &impl->immutable_db_options_, impl->file_options_,
      impl->table_cache_.get(), impl->write_buffer_manager_,
      &impl->write_controller_, impl->io_tracer_));
  impl->column_family_memtables_.reset(
      new ColumnFamilyMemTablesImpl(impl->versions_->GetColumnFamilySet()));
  impl->wal_in_db_path_ = impl->immutable_db_options_.IsWalDirSameAsDBPath();

  impl->mutex_.Lock();
  s = impl->Recover(column_families, true, false, false);
  if (s.ok()) {
    for (auto cf : column_families) {
      auto cfd =
          impl->versions_->GetColumnFamilySet()->GetColumnFamily(cf.name);
      if (nullptr == cfd) {
        s = Status::InvalidArgument("Column family not found", cf.name);
        break;
      }
      handles->push_back(new ColumnFamilyHandleImpl(cfd, impl, &impl->mutex_));
    }
  }
  SuperVersionContext sv_context(true /* create_superversion */);
  if (s.ok()) {
    for (auto cfd : *impl->versions_->GetColumnFamilySet()) {
      sv_context.NewSuperVersion();
      cfd->InstallSuperVersion(&sv_context, &impl->mutex_);
    }
  }
  impl->mutex_.Unlock();
  sv_context.Clean();
  if (s.ok()) {
    *dbptr = impl;
    for (auto h : *handles) {
      impl->NewThreadStatusCfInfo(
          static_cast_with_check<ColumnFamilyHandleImpl>(h)->cfd());
    }
  } else {
    for (auto h : *handles) {
      delete h;
    }
    handles->clear();
    delete impl;
  }
  return s;
}

Status DBImplSecondary::CompactWithoutInstallation(
    const OpenAndCompactOptions& options, ColumnFamilyHandle* cfh,
    const CompactionServiceInput& input, CompactionServiceResult* result) {
  if (options.canceled && options.canceled->load(std::memory_order_acquire)) {
    return Status::Incomplete(Status::SubCode::kManualCompactionPaused);
  }
  InstrumentedMutexLock l(&mutex_);
  auto cfd = static_cast_with_check<ColumnFamilyHandleImpl>(cfh)->cfd();
  if (!cfd) {
    return Status::InvalidArgument("Cannot find column family" +
                                   cfh->GetName());
  }

  std::unordered_set<uint64_t> input_set;
  for (const auto& file_name : input.input_files) {
    input_set.insert(TableFileNameToNumber(file_name));
  }

  auto* version = cfd->current();

  ColumnFamilyMetaData cf_meta;
  version->GetColumnFamilyMetaData(&cf_meta);

  const MutableCFOptions* mutable_cf_options = cfd->GetLatestMutableCFOptions();
  ColumnFamilyOptions cf_options = cfd->GetLatestCFOptions();
  VersionStorageInfo* vstorage = version->storage_info();

  // Use comp_options to reuse some CompactFiles functions
  CompactionOptions comp_options;
  comp_options.compression = kDisableCompressionOption;
  comp_options.output_file_size_limit = MaxFileSizeForLevel(
      *mutable_cf_options, input.output_level, cf_options.compaction_style,
      vstorage->base_level(), cf_options.level_compaction_dynamic_level_bytes);

  std::vector<CompactionInputFiles> input_files;
  Status s = cfd->compaction_picker()->GetCompactionInputsFromFileNumbers(
      &input_files, &input_set, vstorage, comp_options);
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<Compaction> c;
  assert(cfd->compaction_picker());
  c.reset(cfd->compaction_picker()->CompactFiles(
      comp_options, input_files, input.output_level, vstorage,
      *mutable_cf_options, mutable_db_options_, 0));
  assert(c != nullptr);

  c->FinalizeInputInfo(version);

  // Create output directory if it's not existed yet
  std::unique_ptr<FSDirectory> output_dir;
  s = CreateAndNewDirectory(fs_.get(), secondary_path_, &output_dir);
  if (!s.ok()) {
    return s;
  }

  LogBuffer log_buffer(InfoLogLevel::INFO_LEVEL,
                       immutable_db_options_.info_log.get());

  const int job_id = next_job_id_.fetch_add(1);

  // use primary host's db_id for running the compaction, but db_session_id is
  // using the local one, which is to make sure the unique id is unique from
  // the remote compactors. Because the id is generated from db_id,
  // db_session_id and orig_file_number, unlike the local compaction, remote
  // compaction cannot guarantee the uniqueness of orig_file_number, the file
  // number is only assigned when compaction is done.
  CompactionServiceCompactionJob compaction_job(
      job_id, c.get(), immutable_db_options_, mutable_db_options_,
      file_options_for_compaction_, versions_.get(), &shutting_down_,
      &log_buffer, output_dir.get(), stats_, &mutex_, &error_handler_,
      input.snapshots, table_cache_, &event_logger_, dbname_, io_tracer_,
      options.canceled ? *options.canceled : kManualCompactionCanceledFalse_,
      input.db_id, db_session_id_, secondary_path_, input, result);

  mutex_.Unlock();
  s = compaction_job.Run();
  mutex_.Lock();

  // clean up
  compaction_job.io_status().PermitUncheckedError();
  compaction_job.CleanupCompaction();
  c->ReleaseCompactionFiles(s);
  c.reset();

  TEST_SYNC_POINT_CALLBACK("DBImplSecondary::CompactWithoutInstallation::End",
                           &s);
  result->status = s;
  return s;
}

Status DB::OpenAndCompact(
    const OpenAndCompactOptions& options, const std::string& name,
    const std::string& output_directory, const std::string& input,
    std::string* output,
    const CompactionServiceOptionsOverride& override_options) {
  if (options.canceled && options.canceled->load(std::memory_order_acquire)) {
    return Status::Incomplete(Status::SubCode::kManualCompactionPaused);
  }
  CompactionServiceInput compaction_input;
  Status s = CompactionServiceInput::Read(input, &compaction_input);
  if (!s.ok()) {
    return s;
  }

  compaction_input.db_options.max_open_files = -1;
  compaction_input.db_options.compaction_service = nullptr;
  if (compaction_input.db_options.statistics) {
    compaction_input.db_options.statistics.reset();
  }
  compaction_input.db_options.env = override_options.env;
  compaction_input.db_options.file_checksum_gen_factory =
      override_options.file_checksum_gen_factory;
  compaction_input.db_options.statistics = override_options.statistics;
  compaction_input.column_family.options.comparator =
      override_options.comparator;
  compaction_input.column_family.options.merge_operator =
      override_options.merge_operator;
  compaction_input.column_family.options.compaction_filter =
      override_options.compaction_filter;
  compaction_input.column_family.options.compaction_filter_factory =
      override_options.compaction_filter_factory;
  compaction_input.column_family.options.prefix_extractor =
      override_options.prefix_extractor;
  compaction_input.column_family.options.table_factory =
      override_options.table_factory;
  compaction_input.column_family.options.sst_partitioner_factory =
      override_options.sst_partitioner_factory;
  compaction_input.column_family.options.table_properties_collector_factories =
      override_options.table_properties_collector_factories;
  compaction_input.db_options.listeners = override_options.listeners;

  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.push_back(compaction_input.column_family);
  // TODO: we have to open default CF, because of an implementation limitation,
  // currently we just use the same CF option from input, which is not collect
  // and open may fail.
  if (compaction_input.column_family.name != kDefaultColumnFamilyName) {
    column_families.emplace_back(kDefaultColumnFamilyName,
                                 compaction_input.column_family.options);
  }

  DB* db;
  std::vector<ColumnFamilyHandle*> handles;

  s = DB::OpenAsSecondary(compaction_input.db_options, name, output_directory,
                          column_families, &handles, &db);
  if (!s.ok()) {
    return s;
  }

  CompactionServiceResult compaction_result;
  DBImplSecondary* db_secondary = static_cast_with_check<DBImplSecondary>(db);
  assert(handles.size() > 0);
  s = db_secondary->CompactWithoutInstallation(
      options, handles[0], compaction_input, &compaction_result);

  Status serialization_status = compaction_result.Write(output);

  for (auto& handle : handles) {
    delete handle;
  }
  delete db;
  if (s.ok()) {
    return serialization_status;
  } else {
    serialization_status.PermitUncheckedError();
  }
  return s;
}

Status DB::OpenAndCompact(
    const std::string& name, const std::string& output_directory,
    const std::string& input, std::string* output,
    const CompactionServiceOptionsOverride& override_options) {
  return OpenAndCompact(OpenAndCompactOptions(), name, output_directory, input,
                        output, override_options);
}


}  // namespace ROCKSDB_NAMESPACE
