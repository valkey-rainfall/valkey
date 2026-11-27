/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Member -> record table of a btree-encoded sorted set. See zset_table.h. */

#include "server.h"
#include "zset_table.h"
#include "zsettab.h"

#include <assert.h>

uint64_t genHashFunctionConfigurableSeed(const char *buf, size_t len);

/* ---------- member hash ---------- */

static inline uint64_t zsetHash(const char *buf, size_t len) {
    return genHashFunctionConfigurableSeed(buf, len);
}

/* ---------- records ---------- */

static inline uint64_t itemHash(const OrderedIndexItem *item) {
    const char *p;
    size_t len;
    orderedIndexItemGetElement(item, &p, &len);
    return zsetHash(p, len);
}

typedef struct lookupKey {
    const char *p;
    size_t len;
} lookupKey;

static inline bool itemEquals(const OrderedIndexItem *item, const lookupKey *k) {
    const char *p;
    size_t len;
    orderedIndexItemGetElement(item, &p, &len);
    return len == k->len && memcmp(p, k->p, len) == 0;
}

/* An entry is the record pointer as is. */
static inline uint64_t encode8(const OrderedIndexItem *item) {
    return (uint64_t)(uintptr_t)item;
}

static inline OrderedIndexItem *decode8(uint64_t h) {
    return (OrderedIndexItem *)(uintptr_t)h;
}

static uint64_t hash8(void *ctx, uint64_t h) {
    UNUSED(ctx);
    return itemHash(decode8(h));
}
static bool eq8(void *ctx, uint64_t h, const void *key) {
    UNUSED(ctx);
    return itemEquals(decode8(h), key);
}
static void pf8(void *ctx, uint64_t h) {
    UNUSED(ctx);
    valkey_prefetch(decode8(h));
}

static const zsettab8Type type8 = {.hashHandle = hash8, .keyEquals = eq8, .prefetchHandle = pf8};

/* zsetTable is the opaque name of the zsettab8 for the callers. */
static inline zsettab8 *t8(const zsetTable *t) {
    return (zsettab8 *)t;
}
static inline zsetTable *wrap8(zsettab8 *p) {
    return (zsetTable *)p;
}

zsetTable *zsetTableCreate(void) {
    return wrap8(zsettab8Create(&type8, NULL));
}

void zsetTableRelease(zsetTable *t) {
    if (!t) return;
    zsettab8Release(t8(t));
}

size_t zsetTableSize(const zsetTable *t) {
    return zsettab8Size(t8(t));
}

size_t zsetTableMemUsage(const zsetTable *t) {
    return zsettab8MemUsage(t8(t));
}

size_t zsetTableBuckets(const zsetTable *t) {
    return zsettab8Buckets(t8(t));
}

bool zsetTableIsRehashing(const zsetTable *t) {
    return zsettab8IsRehashing(t8(t));
}

void zsetTableExpand(zset *zs, size_t n) {
    zsettab8Expand(t8(zs->tab), n);
}

/* ---------- lookups and writes ---------- */

OrderedIndexItem *zsetTableFind(zset *zs, const char *ele, size_t len) {
    lookupKey k = {ele, len};
    uint64_t hash = zsetHash(ele, len);
    uint64_t h;
    if (!zsettab8Find(t8(zs->tab), hash, &k, &h)) return NULL;
    return decode8(h);
}

uint32_t zsetTableFindBatch(zset *zs, int n, const char *const *eles, const size_t *lens, OrderedIndexItem **items) {
    serverAssert(n <= ZSET_TABLE_BATCH_MAX);
    lookupKey k[ZSET_TABLE_BATCH_MAX];
    const void *keys[ZSET_TABLE_BATCH_MAX];
    uint64_t hashes[ZSET_TABLE_BATCH_MAX], h[ZSET_TABLE_BATCH_MAX];
    for (int i = 0; i < n; i++) {
        k[i].p = eles[i];
        k[i].len = lens[i];
        keys[i] = &k[i];
        hashes[i] = zsetHash(eles[i], lens[i]);
    }
    uint32_t found = zsettab8FindBatch(t8(zs->tab), n, hashes, keys, h);
    for (int i = 0; i < n; i++)
        if (found & (1u << i)) items[i] = decode8(h[i]);
    return found;
}

void zsetTableAdd(zset *zs, const OrderedIndexItem *item) {
    zsettab8Add(t8(zs->tab), itemHash(item), encode8(item));
}

OrderedIndexItem *zsetTableDelete(zset *zs, const char *ele, size_t len) {
    lookupKey k = {ele, len};
    uint64_t hash = zsetHash(ele, len);
    uint64_t h;
    if (!zsettab8Delete(t8(zs->tab), hash, &k, &h)) return NULL;
    return decode8(h);
}

void zsetTableDeleteItem(zset *zs, const OrderedIndexItem *item) {
    bool ok = zsettab8DeleteHandle(t8(zs->tab), itemHash(item), encode8(item));
    serverAssert(ok);
}

/* One record moved: rewrite its entry. Matches the entry by old handle (a
 * value; the old bytes may be gone) and hashes the new record. */
long long zset_table_rewrites = 0;

void zsetTableMoved(const OrderedIndexItem *old_item, const OrderedIndexItem *new_item, void *privdata) {
    zset *zs = privdata;
    zset_table_rewrites++;
    bool ok = zsettab8Replace(t8(zs->tab), itemHash(new_item), encode8(old_item), encode8(new_item));
    serverAssert(ok);
}

/* All records of a rebuilt or relocated leaf: hashes from the new records,
 * prefetch of the home buckets, then the rewrites. */
void zsetTableMovedBatch(const OrderedIndexItem *const *old_items, const OrderedIndexItem *const *new_items, int n, void *privdata) {
    zset *zs = privdata;
    zset_table_rewrites += n;
    uint64_t hashes[ORDERED_INDEX_MOVE_BATCH_MAX];
    uint64_t oh[ORDERED_INDEX_MOVE_BATCH_MAX], nh[ORDERED_INDEX_MOVE_BATCH_MAX];
    serverAssert(n <= ORDERED_INDEX_MOVE_BATCH_MAX);
    for (int i = 0; i < n; i++) {
        hashes[i] = itemHash(new_items[i]);
        zsettab8PrefetchHash(t8(zs->tab), hashes[i]);
    }
    for (int i = 0; i < n; i++) {
        oh[i] = encode8(old_items[i]);
        nh[i] = encode8(new_items[i]);
    }
    bool ok = zsettab8ReplaceBatch(t8(zs->tab), n, hashes, oh, nh);
    serverAssert(ok);
}

/* ---------- scan, random, defrag, rehash ---------- */

typedef struct scanCtx {
    zsetTableScanFn fn;
    void *privdata;
} scanCtx;

static void scanFn8(void *privdata, uint64_t h) {
    scanCtx *c = privdata;
    c->fn(c->privdata, decode8(h));
}

/* The rehash is paused for the call, as hashtableScan does: a callback that deletes or updates
 * members (module ScanKey) must not move entries or free a bucket array under the emit loop (a
 * resize that starts inside the callback only allocates the new table). */
unsigned long zsetTableScan(zset *zs, unsigned long cursor, zsetTableScanFn fn, void *privdata) {
    zsetTable *t = zs->tab;
    scanCtx c = {fn, privdata};
    zsettab8PauseRehashing(t8(t));
    cursor = zsettab8Scan(t8(t), cursor, scanFn8, &c);
    zsettab8ResumeRehashing(t8(t));
    return cursor;
}

bool zsetTableFairRandom(zsetTable *t, OrderedIndexItem **item) {
    uint64_t h;
    if (!zsettab8FairRandom(t8(t), &h)) return false;
    *item = decode8(h);
    return true;
}

void zsetTableDefrag(zset *zs, void *(*defragfn)(void *)) {
    zsettab8 *p = t8(zs->tab);
    zsettab8 *np = defragfn(p);
    if (np) p = np;
    zsettab8Defrag(p, defragfn);
    zs->tab = wrap8(p);
}

void zsetTablePauseRehashing(zsetTable *t) {
    zsettab8PauseRehashing(t8(t));
}

void zsetTableResumeRehashing(zsetTable *t) {
    zsettab8ResumeRehashing(t8(t));
}

void zsetTablePauseAutoShrink(zset *zs) {
    zsettab8PauseAutoShrink(t8(zs->tab));
}

void zsetTableResumeAutoShrink(zset *zs) {
    zsettab8ResumeAutoShrink(t8(zs->tab));
}

bool zsetTableRehashSteps(zsetTable *t, int steps) {
    return zsettab8RehashSteps(t8(t), steps);
}

bool zsetTableValidate(zsetTable *t) {
    return zsettab8Validate(t8(t));
}
