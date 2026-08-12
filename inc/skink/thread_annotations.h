// Copyright 2022 Google LLC
// Author: Sean McAllister

#pragma once

#include <shared_mutex>

#if defined(__clang__)
#define SK_ATTRIBUTE(x) __attribute__((x))
#else
#define SK_ATTRIBUTE(x)
#endif

#define SK_CAPABILITY(x) SK_ATTRIBUTE(capability(x))
#define SK_SCOPED_CAPABILITY SK_ATTRIBUTE(scoped_lockable)
#define SK_GUARDED_BY(x) SK_ATTRIBUTE(guarded_by(x))
#define SK_LOCKS_EXCLUDED(...) SK_ATTRIBUTE(locks_excluded(__VA_ARGS__))
#define SK_SHARED_LOCKS_REQUIRED(...) \
  SK_ATTRIBUTE(shared_locks_required(__VA_ARGS__))
#define SK_ACQUIRED_AFTER(...) SK_ATTRIBUTE(acquired_after(__VA_ARGS__))
#define SK_EXCLUSIVE_LOCK_FUNCTION(...) \
  SK_ATTRIBUTE(exclusive_lock_function(__VA_ARGS__))
#define SK_SHARED_LOCK_FUNCTION(...) \
  SK_ATTRIBUTE(shared_lock_function(__VA_ARGS__))
#define SK_UNLOCK_FUNCTION(...) SK_ATTRIBUTE(unlock_function(__VA_ARGS__))
#define SK_NO_THREAD_SAFETY_ANALYSIS SK_ATTRIBUTE(no_thread_safety_analysis)

namespace sk {

// std::shared_mutex does not expose Clang thread-safety attributes. This thin
// wrapper makes its locking contract visible to static analysis without
// changing its runtime behavior.
class SK_CAPABILITY("mutex") shared_mutex {
 public:
  void lock() SK_EXCLUSIVE_LOCK_FUNCTION() { mutex_.lock(); }
  void unlock() SK_UNLOCK_FUNCTION() { mutex_.unlock(); }
  void lock_shared() SK_SHARED_LOCK_FUNCTION() { mutex_.lock_shared(); }
  void unlock_shared() SK_UNLOCK_FUNCTION() { mutex_.unlock_shared(); }

 private:
  std::shared_mutex mutex_;
};

class SK_SCOPED_CAPABILITY writer_mutex_lock {
 public:
  explicit writer_mutex_lock(shared_mutex &mutex)
      SK_EXCLUSIVE_LOCK_FUNCTION(mutex)
      : mutex_(mutex), locked_(true) {
    mutex_.lock();
  }
  ~writer_mutex_lock() SK_UNLOCK_FUNCTION() {
    if (locked_) mutex_.unlock();
  }

  void lock() SK_EXCLUSIVE_LOCK_FUNCTION() {
    mutex_.lock();
    locked_ = true;
  }
  void unlock() SK_UNLOCK_FUNCTION() {
    mutex_.unlock();
    locked_ = false;
  }

  writer_mutex_lock(const writer_mutex_lock &)            = delete;
  writer_mutex_lock &operator=(const writer_mutex_lock &) = delete;

 private:
  shared_mutex &mutex_;
  bool locked_;
};

class SK_SCOPED_CAPABILITY reader_mutex_lock {
 public:
  explicit reader_mutex_lock(shared_mutex &mutex) SK_SHARED_LOCK_FUNCTION(mutex)
      : mutex_(mutex), locked_(true) {
    mutex_.lock_shared();
  }
  ~reader_mutex_lock() SK_UNLOCK_FUNCTION() {
    if (locked_) mutex_.unlock_shared();
  }

  void lock() SK_SHARED_LOCK_FUNCTION() {
    mutex_.lock_shared();
    locked_ = true;
  }
  void unlock() SK_UNLOCK_FUNCTION() {
    mutex_.unlock_shared();
    locked_ = false;
  }

  reader_mutex_lock(const reader_mutex_lock &)            = delete;
  reader_mutex_lock &operator=(const reader_mutex_lock &) = delete;

 private:
  shared_mutex &mutex_;
  bool locked_;
};

}  // namespace sk
