/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef ZSETTAB_H
#define ZSETTAB_H

/* Compact hash table for sorted sets: maps a record handle to its place in the
 * set. The table stores only the handle (5 or 8 bytes) and a 1 byte hash
 * fragment per entry, 10 or 6 entries per 64 byte bucket. The key (the member)
 * lives in the record and is reached through the callbacks of the type struct.
 *
 * Callers pass the 64-bit hash of the key to every call, so a key is hashed
 * once. The table never stores the hash; to rehash it asks the type for the
 * hash of a handle.
 *
 * Overflow: an entry whose home bucket is full is stored in one of the next two
 * buckets. Two bits per slot tell which home it belongs to and each bucket
 * counts the entries of its home that live further on, so a lookup reads one
 * line unless that count is not zero. The rare entry that finds no room goes
 * to a small per-table stash that triggers a resize when it grows.
 *
 * Sizes: powers of two below ZSETTAB_FINE_FROM buckets, then four steps per
 * doubling (5, 6, 7, 8 times a power of two). The bucket of a key is
 * ((uint32_t)hash * buckets) >> 32, the scan cursor is a position in the 32 bit
 * key space, so scans survive growth and shrink: an entry present for the
 * whole scan is emitted exactly once, an entry added or deleted during the
 * scan at most once (the exact contract is at zsettabXScan in zsettab_decl.h).
 *
 * Two widths are built from one implementation (zsettab_impl.h), because the
 * slot count and the entry packing differ per width and a runtime width would
 * cost a branch on every slot access:
 *   zsettab5*  5 byte handles (low 40 bits of a uint64_t), 10 per bucket
 *   zsettab8*  8 byte handles (uint64_t), 6 per bucket
 * The API is the same for both; only the names differ.
 *
 * Not thread safe. Lookups advance an incremental rehash, so they are not
 * const either. */

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define ZSETTAB_BATCH_MAX 16

/* Opaque state of an incremental lookup (zsettabXFindInit / FindStep), for the key prefetcher. */
typedef uint64_t zsettabFindState[6];

/* Optional, set once by the server after the background threads exist. When set, a retired spill table of 1 MB or
 * more is freed by that thread instead of in the command that ends a rehash: freeing a 28 MB spill table (the spill
 * of a 100M member set) takes about 4 ms. NULL = free inline (unit tests). */
extern void (*zsettabAsyncFreeHook)(void (*job)(void **args), void *arg);
/* Called when a table starts (1) or ends (0) an incremental rehash, so the
 * server can drive the rest of it from serverCron (zsetTableIncrementalRehash). The table
 * pointer is the opaque zsettab5/zsettab8 struct; the width is the second argument. */
extern void (*zsettabRehashStateHook)(void *table, int width, int starting);
/* Fork-aware resize policy, as hashtable.c's. 0 = allow (grow at FILL_HIGH, shrink
 * at FILL_LOW); 1 = avoid (a fork child is active: grow only when the table is nearly full of its
 * slots, 95%, and never shrink, so the bucket arrays are not rewritten under copy-on-write);
 * 2 = forbid (inside a fork child: no resize at all). */
extern int zsettabResizePolicy;
#define ZSETTAB_RESIZE_ALLOW 0
#define ZSETTAB_RESIZE_AVOID 1
#define ZSETTAB_RESIZE_FORBID 2

#define ZT_HANDLE uint64_t
#define ZT_T zsettab5
#define ZT_TYPE zsettab5Type
#define ZT_SCANFN zsettab5ScanFunction
#define ZT_NAME(x) zsettab5##x
#include "zsettab_decl.h"
#undef ZT_T
#undef ZT_TYPE
#undef ZT_SCANFN
#undef ZT_NAME

#define ZT_T zsettab8
#define ZT_TYPE zsettab8Type
#define ZT_SCANFN zsettab8ScanFunction
#define ZT_NAME(x) zsettab8##x
#include "zsettab_decl.h"
#undef ZT_HANDLE
#undef ZT_T
#undef ZT_TYPE
#undef ZT_SCANFN
#undef ZT_NAME

#endif
