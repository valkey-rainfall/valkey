/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Member -> record table of a btree-encoded sorted set.
 *
 * The records ([8 B score][member]) live inside the leaves of the ordered
 * index; this table maps a member to its record. It is a compact zsettab
 * (zsettab.h) with 8 byte entries, the record pointer as is, 6 per 64 B
 * bucket. Every record move in the index is reported to this table (moved
 * hooks), which rewrites the entry. */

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
bool zsetTableIsRehashing(const zsetTable *t);
void zsetTableExpand(struct zset *zs, size_t n);
/* The record of a member, or NULL. */
OrderedIndexItem *zsetTableFind(struct zset *zs, const char *ele, size_t len);
/* Up to ZSET_TABLE_BATCH_MAX lookups with overlapping misses; bit i of the
 * result is set when eles[i] was found (items[i] set). */
uint32_t zsetTableFindBatch(struct zset *zs, int n, const char *const *eles, const size_t *lens, OrderedIndexItem **items);
/* Adds the record of a member that is not in the table. */
void zsetTableAdd(struct zset *zs, const OrderedIndexItem *item);
/* Deletes a member's entry and returns its record, or NULL if absent. */
OrderedIndexItem *zsetTableDelete(struct zset *zs, const char *ele, size_t len);
/* Deletes the entry of a record that is still readable. */
void zsetTableDeleteItem(struct zset *zs, const OrderedIndexItem *item);
/* Moved hooks for the ordered index (privdata = the zset). */
void zsetTableMoved(const OrderedIndexItem *old_item, const OrderedIndexItem *new_item, void *privdata);
void zsetTableMovedBatch(const OrderedIndexItem *const *old_items, const OrderedIndexItem *const *new_items, int n, void *privdata);
/* Stable-cursor scan (ZSCAN, module ScanKey), see zsettab8Scan in zsettab_decl.h for the contract: a
 * member present for the whole scan is returned exactly once, a member added or deleted during the
 * scan at most once. The rehash is paused for the call (as hashtableScan does), so the callback may
 * delete or update members of zs; deleting the current member is safe (a resize the callback starts
 * only allocates the new table). It must not delete the key. */
typedef void (*zsetTableScanFn)(void *privdata, const OrderedIndexItem *item);
unsigned long zsetTableScan(struct zset *zs, unsigned long cursor, zsetTableScanFn fn, void *privdata);
bool zsetTableFairRandom(zsetTable *t, OrderedIndexItem **item);
/* Reallocates the table's own blocks (entries need no change). */
void zsetTableDefrag(struct zset *zs, void *(*defragfn)(void *));
void zsetTablePauseRehashing(zsetTable *t);
void zsetTableResumeRehashing(zsetTable *t);
/* Around a loop of many deletes: no shrink starts until the resume, which runs one shrink check
 * (as hashtablePauseAutoShrink). */
void zsetTablePauseAutoShrink(struct zset *zs);
void zsetTableResumeAutoShrink(struct zset *zs);
/* Runs incremental rehash steps; true while a rehash is still running. */
bool zsetTableRehashSteps(zsetTable *t, int steps);
/* Table entries rewritten because their record moved (process wide, INFO
 * stats zset_index_moves). */
extern long long zset_table_rewrites;

/* ---- Test hooks (unit tests only) ---- */
/* Bucket and entry check against the records. */
bool zsetTableValidate(zsetTable *t);

#endif
