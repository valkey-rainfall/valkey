/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Member -> record table of a btree-encoded sorted set.
 *
 * The records ([8 B score][member]) live inside the leaves of the ordered
 * index; this table maps a member to its record. It is a compact zsettab with
 * one of two entry formats, chosen per table:
 *
 *   WIN5  5 byte entries, 10 per 64 B bucket. An entry is a window index
 *         (6 bits) and the low 30 bits of the record address. The process
 *         keeps one table of up to 64 window bases (1 GB aligned, address
 *         >> 30). Used only when the record address has bits 48..63 zero and
 *         its window is in (or fits into) the window table. No pointer bits
 *         are used as tags: the entry holds address bits only.
 *   PTR8  8 byte entries (the record pointer as is), 6 per bucket. The
 *         fallback: chosen at creation when a test forces it
 *         (zsetTableSetForcePtr8) or the allocator returns pointers with high
 *         bits set (for example tagged pointers), and taken by a whole-table
 *         rebuild when a WIN5 table meets an address it cannot encode.
 *
 * Every record move in the index is reported to this table (moved hooks),
 * which rewrites the entry. The tagged table pointer (bit 0 set = PTR8) uses
 * only a low bit freed by the 16 B alignment of the table struct. */

#ifndef ZSET_TABLE_H
#define ZSET_TABLE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "ordered_index.h"

typedef struct zsetTable zsetTable;
struct zset;

#define ZSET_TABLE_BATCH_MAX 16

zsetTable *zsetTableCreate(void);
void zsetTableRelease(zsetTable *t);
size_t zsetTableSize(const zsetTable *t);
size_t zsetTableMemUsage(const zsetTable *t);
size_t zsetTableBuckets(const zsetTable *t);
bool zsetTableIsPtr8(const zsetTable *t);
bool zsetTableIsRehashing(const zsetTable *t);
void zsetTableExpand(struct zset *zs, size_t n);
/* The record of a member, or NULL. */
OrderedIndexItem *zsetTableFind(struct zset *zs, const char *ele, size_t len);
/* Incremental lookup for the key prefetcher (memory_prefetch.c): Init hashes
 * the member and prefetches its home bucket; every Step prefetches the next
 * line a lookup would read (an overflow bucket, a candidate record) and
 * returns true while another step is useful. The command does the real lookup. */
typedef uint64_t zsetTablePrefetchState[10];
void zsetTablePrefetchInit(zsetTablePrefetchState *st, struct zset *zs, const char *ele, size_t len);
bool zsetTablePrefetchStep(zsetTablePrefetchState *st);
/* Up to ZSET_TABLE_BATCH_MAX lookups with overlapping misses; bit i of the
 * result is set when eles[i] was found (items[i] set). */
uint32_t zsetTableFindBatch(struct zset *zs, int n, const char *const *eles, const size_t *lens, OrderedIndexItem **items);
/* Adds the record of a member that is not in the table. */
void zsetTableAdd(struct zset *zs, const OrderedIndexItem *item);
/* Find that also returns the member hash, and Add with a hash from zsetTableFindHash of the same member. */
OrderedIndexItem *zsetTableFindHash(struct zset *zs, const char *ele, size_t len, uint64_t *hash_out);
void zsetTableAddHashed(struct zset *zs, const OrderedIndexItem *item, uint64_t hash);
/* Deletes a member's entry and returns its record, or NULL if absent. */
OrderedIndexItem *zsetTableDelete(struct zset *zs, const char *ele, size_t len);
/* Deletes the entry of a record that is still readable. */
void zsetTableDeleteItem(struct zset *zs, const OrderedIndexItem *item);
/* Moved hooks for the ordered index (privdata = the zset). */
void zsetTableMoved(const OrderedIndexItem *old_item, const OrderedIndexItem *new_item, void *privdata);
void zsetTableMovedBatch(const OrderedIndexItem *const *old_items, const OrderedIndexItem *const *new_items, int n, void *privdata);
/* Stable-cursor scan (ZSCAN, module ScanKey), see zsettabXScan in zsettab_decl.h for the contract: a
 * member present for the whole scan is returned exactly once, a member added or deleted during the
 * scan at most once. One exception: a callback that adds members can rebuild a WIN5 table as PTR8;
 * the call then runs again on the new table and the members it emitted before the rebuild come out
 * twice (zsetTableScan), a duplicate, which SCAN allows. The rehash is paused for the call (as
 * hashtableScan does), so the callback may delete or update members of zs; deleting the current
 * member is safe (a resize the callback starts only allocates the new table). It must not delete
 * the key. */
typedef void (*zsetTableScanFn)(void *privdata, const OrderedIndexItem *item);
unsigned long zsetTableScan(struct zset *zs, unsigned long cursor, zsetTableScanFn fn, void *privdata);
bool zsetTableFairRandom(zsetTable *t, OrderedIndexItem **item);
/* Fork child only: releases the bucket arrays to the OS (the table is unusable after). */
void zsetTableDismiss(zsetTable *t);
/* Reallocates the table's own blocks (entries need no change). */
void zsetTableDefrag(struct zset *zs, void *(*defragfn)(void *));
void zsetTablePauseRehashing(zsetTable *t);
void zsetTableResumeRehashing(zsetTable *t);
/* Around a loop of many deletes: no shrink starts until the resume, which runs one shrink check
 * (as hashtablePauseAutoShrink). The table may be rebuilt as PTR8 in between, so pass the zset. */
void zsetTablePauseAutoShrink(struct zset *zs);
void zsetTableResumeAutoShrink(struct zset *zs);
/* Runs incremental rehash steps; true while a rehash is still running. */
bool zsetTableRehashSteps(zsetTable *t, int steps);
/* Server start, after bioInit(): free big retired spill tables in the lazy-free thread, and
 * register the rehash list for zsetTableIncrementalRehash. */
void zsetTableInitAsyncFree(void);
/* serverCron: moves the pending rehash of zset tables forward for at most threshold_us; returns the time spent. */
uint64_t zsetTableIncrementalRehash(uint64_t threshold_us);
/* Main thread only, before a zset (or a whole keyspace) is handed to the lazy-free thread: the
 * table leaves the main-thread-only list of rehashing tables, so the release off the main thread
 * touches no shared state. */
void zsetTableUnlistRehash(struct zset *zs);
void zsetTableUnlistAllRehash(void);
/* Fork-aware resize policy: 0 allow, 1 avoid (child active), 2 forbid (in a child); see zsettab.h. */
void zsetTableSetResizePolicy(int policy);
/* Table entries rewritten because their record moved (process wide, INFO
 * stats zset_index_moves). */
extern long long zset_table_rewrites;
/* DEBUG HTSTATS-KEY: number of 1 GB windows in use by WIN5 entries (process
 * wide). */
int zsetTableWindowsUsed(void);

/* ---- Test hooks (unit tests only) ---- */
/* Bucket and entry check against the records. */
bool zsetTableValidate(zsetTable *t);
/* Force the PTR8 format for tables created from now on (1), back to the
 * default (0). Returns the previous setting. */
int zsetTableSetForcePtr8(int force);
/* Rebuild a WIN5 table as PTR8 now. */
void zsetTableConvertToPtr8(struct zset *zs);
/* The n-th encode of a new WIN5 handle from now on fails (as if a 65th window
 * were needed), which makes that table rebuild as PTR8. 0 = off. */
void zsetTableFailNewEncodeAfter(long n);

#endif
