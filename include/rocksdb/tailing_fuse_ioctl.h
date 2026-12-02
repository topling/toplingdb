//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#ifndef ROCKSDB_TAILING_FUSE_IOCTL_H_
#define ROCKSDB_TAILING_FUSE_IOCTL_H_

// Private ioctls for the tailing-read FUSE filesystem (libfuse
// example/passthrough_hp.cc):
//
//   ioctl(fd, IOCTL_FUSE_TAILING_READ_ON/OFF, 0) sets the per-open-file
//   blocking mode.  Off by default, so a recovery read returns EOF instead
//   of waiting.  Turning it off also wakes readers already waiting, so the
//   stop path can just disable blocking.  The setting persists until changed
//   or the file is closed.  The daemon's --tailing-read-timeout must still
//   be non-zero for blocking to happen.
//
// 0xED02-0xED03 (type 0xED, dir NONE, size 0) need neither <sys/ioctl.h>
// nor _IO().  Keep in sync with the libfuse header.
#define IOCTL_FUSE_TAILING_READ_ON 0xED02u
#define IOCTL_FUSE_TAILING_READ_OFF 0xED03u

#endif  // ROCKSDB_TAILING_FUSE_IOCTL_H_
