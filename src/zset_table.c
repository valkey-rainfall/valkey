/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Member -> record table of a btree-encoded sorted set. See zset_table.h. */

#include "server.h"
#include "zset_table.h"
#include "zsettab.h"
#include "bio.h"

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

/* WIN5 tables that a zsetTableScan is reading right now (a stack: a module ScanKey callback may scan
 * another key). A rebuild of such a table must not free it under the scan; the scan frees it when it
 * returns. After the rebuild the scan stops reading the old table and restarts its current call on
 * the new table (zsetTableScan). */
typedef struct scanGuard {
    zsettab5 *src;
    bool converted;
    struct scanGuard *up;
} scanGuard;
static scanGuard *scan_top = NULL;

/* ---------- WIN5 handles ---------- */

#define WIN_BITS 30
#define WIN_MASK ((((uint64_t)1) << WIN_BITS) - 1)
#define WIN_MAX 64 /* 6 bit window index */

/* Window bases, append only (an index once given out never changes). */
static uintptr_t win_key[WIN_MAX];
static int win_used;
static int win_last;

static inline int winIndex(uintptr_t a) {
    uintptr_t k = a >> WIN_BITS;
    if (win_used && win_key[win_last] == k) return win_last;
    for (int i = 0; i < win_used; i++) {
        if (win_key[i] == k) {
            win_last = i;
            return i;
        }
    }
    if (win_used == WIN_MAX) return -1;
    win_key[win_used] = k;
    win_last = win_used;
    return win_used++;
}

/* Encodes a record address, or returns false when WIN5 cannot hold it: an
 * address with any of bits 48..63 set (tagged or unusual pointers), or a
 * 65th window. */
static inline bool encode5(const OrderedIndexItem *item, uint64_t *h) {
    uintptr_t a = (uintptr_t)item;
    if (a >> 48) return false;
    int w = winIndex(a);
    if (w < 0) return false;
    *h = ((uint64_t)w << WIN_BITS) | (a & WIN_MASK);
    return true;
}

/* Tests: when > 0, the countdown-th encode of a NEW handle (add or move
 * target) fails as if its window did not fit, so the PTR8 rebuild runs at
 * that point. */
static long new_encode_fail_countdown = 0;

static inline bool encode5New(const OrderedIndexItem *item, uint64_t *h) {
    if (unlikely(new_encode_fail_countdown > 0) && --new_encode_fail_countdown == 0) return false;
    return encode5(item, h);
}

void zsetTableFailNewEncodeAfter(long n) {
    new_encode_fail_countdown = n;
}

static inline OrderedIndexItem *decode5(uint64_t h) {
    return (OrderedIndexItem *)((win_key[h >> WIN_BITS] << WIN_BITS) | (uintptr_t)(h & WIN_MASK));
}

static inline uint64_t encode8(const OrderedIndexItem *item) {
    return (uint64_t)(uintptr_t)item;
}

static inline OrderedIndexItem *decode8(uint64_t h) {
    return (OrderedIndexItem *)(uintptr_t)h;
}

static uint64_t hash5(void *ctx, uint64_t h) {
    UNUSED(ctx);
    return itemHash(decode5(h));
}
static bool eq5(void *ctx, uint64_t h, const void *key) {
    UNUSED(ctx);
    return itemEquals(decode5(h), key);
}
static void pf5(void *ctx, uint64_t h) {
    UNUSED(ctx);
    valkey_prefetch(decode5(h));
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

static const zsettab5Type type5 = {.hashHandle = hash5, .keyEquals = eq5, .prefetchHandle = pf5};
static const zsettab8Type type8 = {.hashHandle = hash8, .keyEquals = eq8, .prefetchHandle = pf8};

/* ---------- tagged table pointer ---------- */

#define TAG_PTR8 ((uintptr_t)1)

static inline bool isPtr8(const zsetTable *t) {
    return ((uintptr_t)t & TAG_PTR8) != 0;
}
static inline zsettab5 *t5(const zsetTable *t) {
    return (zsettab5 *)(uintptr_t)t;
}
static inline zsettab8 *t8(const zsetTable *t) {
    return (zsettab8 *)((uintptr_t)t & ~TAG_PTR8);
}
static inline zsetTable *wrap8(zsettab8 *p) {
    assert(((uintptr_t)p & TAG_PTR8) == 0);
    return (zsetTable *)((uintptr_t)p | TAG_PTR8);
}

static int force_ptr8 = 0; /* tests: zsetTableSetForcePtr8 */
static int heap_high_bits = -1; /* -1 not probed, 0 heap pointers fit 48 bits, 1 they do not */

/* WIN5 for a new table unless the heap has addresses the format cannot hold:
 * high bits above bit 47 (probed once), or all 64 windows are taken and the
 * heap's current region is not one of them (then the first add would convert
 * the table to PTR8 anyway). */
static bool useWin5(void) {
    if (force_ptr8) return false;
    if (heap_high_bits < 0) {
        void *p = zmalloc(64);
        heap_high_bits = ((uintptr_t)p >> 48) != 0;
        zfree(p);
    }
    if (heap_high_bits) return false;
    if (win_used == WIN_MAX) {
        void *p = zmalloc(64);
        bool fits = winIndex((uintptr_t)p) >= 0;
        zfree(p);
        return fits;
    }
    return true;
}

int zsetTableSetForcePtr8(int force) {
    int old = force_ptr8;
    force_ptr8 = force;
    return old;
}

int zsetTableWindowsUsed(void) {
    return win_used;
}

zsetTable *zsetTableCreate(void) {
    if (useWin5()) return (zsetTable *)zsettab5Create(&type5, NULL);
    return wrap8(zsettab8Create(&type8, NULL));
}

void zsetTableRelease(zsetTable *t) {
    if (!t) return;
    if (isPtr8(t))
        zsettab8Release(t8(t));
    else
        zsettab5Release(t5(t));
}

size_t zsetTableSize(const zsetTable *t) {
    return isPtr8(t) ? zsettab8Size(t8(t)) : zsettab5Size(t5(t));
}

size_t zsetTableMemUsage(const zsetTable *t) {
    return isPtr8(t) ? zsettab8MemUsage(t8(t)) : zsettab5MemUsage(t5(t));
}

size_t zsetTableBuckets(const zsetTable *t) {
    return isPtr8(t) ? zsettab8Buckets(t8(t)) : zsettab5Buckets(t5(t));
}

bool zsetTableIsPtr8(const zsetTable *t) {
    return isPtr8(t);
}

bool zsetTableIsRehashing(const zsetTable *t) {
    return isPtr8(t) ? zsettab8IsRehashing(t8(t)) : zsettab5IsRehashing(t5(t));
}

void zsetTableExpand(zset *zs, size_t n) {
    if (isPtr8(zs->tab))
        zsettab8Expand(t8(zs->tab), n);
    else
        zsettab5Expand(t5(zs->tab), n);
}

/* ---------- WIN5 -> PTR8 rebuild ---------- */


/* One entry of the WIN5 table: its record is readable (the moved records were removed first). */
static void convertFn(void *privdata, uint64_t h) {
    OrderedIndexItem *rec = decode5(h);
    zsettab8Add((zsettab8 *)privdata, itemHash(rec), encode8(rec));
}

/* Rebuilds the WIN5 table of zs as PTR8. The n records olds[i] are moving to
 * news[i] right now (hashes[i] is the member hash the hook computed from the
 * new record): their entries are removed by handle value first (the old bytes
 * may be gone), so every entry the rebuild decodes is a readable record, and
 * the n new records are added at the end. */
static void convertToPtr8(zset *zs, const uint64_t *hashes, const OrderedIndexItem *const *olds, const OrderedIndexItem *const *news, int n) {
    zsettab5 *src = t5(zs->tab);
    int rehash_paused = zsettab5RehashPaused(src), shrink_paused = zsettab5ShrinkPaused(src);
    /* No rehash step and no shrink while entries are removed (a scan may be reading src). */
    zsettab5PauseRehashing(src);
    for (int i = 0; i < n; i++) {
        uint64_t h;
        /* An old record was stored, so its window exists. */
        bool ok = encode5(olds[i], &h) && zsettab5DeleteHandle(src, hashes[i], h);
        serverAssert(ok);
    }
    zsettab5RestorePauseState(src, rehash_paused, shrink_paused);
    zsettab8 *dst = zsettab8Create(&type8, NULL);
    zsettab8Expand(dst, zsettab5Size(src) + n);
    /* ForEach visits each entry of both live tables once and reads no record (the cursor scan would
     * need the hash of some entries while a rehash runs). */
    zsettab5ForEach(src, convertFn, dst);
    for (int i = 0; i < n; i++) zsettab8Add(dst, hashes[i], encode8(news[i]));
    serverAssert(zsettab8Size(dst) == zsettab5Size(src) + n);
    /* Carry the pause counts (a background iteration or a bulk-delete loop may hold them): the new
     * table must keep them, or the matching resume asserts pause > 0 on a table whose count is 0.
     * A scan reading src holds one rehash+shrink pause each and resumes src itself (not dst), so its
     * pauses stay with src; dst gets the rest. The scans free src when they return (scan guard). */
    int scans = 0;
    for (scanGuard *g = scan_top; g; g = g->up) {
        if (g->src == src) {
            g->converted = true;
            scans++;
        }
    }
    /* The scans reading src must not decode its entries any more (the n moved records are gone from
     * their old addresses): the running Scan call emits nothing more and reads no record, and
     * zsetTableScan restarts it on dst. */
    if (scans) zsettab5ScanStop(src);
    zsettab8RestorePauseState(dst, rehash_paused - scans, shrink_paused - scans);
    if (scans == 0) zsettab5Release(src);
    zs->tab = wrap8(dst);
}

void zsetTableConvertToPtr8(zset *zs) {
    if (!isPtr8(zs->tab)) convertToPtr8(zs, NULL, NULL, NULL, 0);
}

/* ---------- lookups and writes ---------- */

OrderedIndexItem *zsetTableFindHash(zset *zs, const char *ele, size_t len, uint64_t *hash_out) {
    lookupKey k = {ele, len};
    uint64_t hash = zsetHash(ele, len);
    uint64_t h;
    *hash_out = hash;
    if (isPtr8(zs->tab)) {
        if (!zsettab8Find(t8(zs->tab), hash, &k, &h)) return NULL;
        return decode8(h);
    }
    if (!zsettab5Find(t5(zs->tab), hash, &k, &h)) return NULL;
    return decode5(h);
}

OrderedIndexItem *zsetTableFind(zset *zs, const char *ele, size_t len) {
    lookupKey k = {ele, len};
    uint64_t hash = zsetHash(ele, len);
    uint64_t h;
    if (isPtr8(zs->tab)) {
        if (!zsettab8Find(t8(zs->tab), hash, &k, &h)) return NULL;
        return decode8(h);
    }
    if (!zsettab5Find(t5(zs->tab), hash, &k, &h)) return NULL;
    return decode5(h);
}

typedef struct prefetchState {
    zsettabFindState fs;
    lookupKey k; /* the key the table callbacks compare against; must outlive the steps */
    int ptr8;
} prefetchState;
static_assert(sizeof(prefetchState) <= sizeof(zsetTablePrefetchState), "zsetTablePrefetchState too small");

void zsetTablePrefetchInit(zsetTablePrefetchState *st, zset *zs, const char *ele, size_t len) {
    prefetchState *s = (prefetchState *)st;
    s->k.p = ele;
    s->k.len = len;
    s->ptr8 = isPtr8(zs->tab);
    uint64_t hash = zsetHash(ele, len);
    if (s->ptr8)
        zsettab8FindInit(&s->fs, t8(zs->tab), hash, &s->k);
    else
        zsettab5FindInit(&s->fs, t5(zs->tab), hash, &s->k);
}

bool zsetTablePrefetchStep(zsetTablePrefetchState *st) {
    prefetchState *s = (prefetchState *)st;
    return s->ptr8 ? zsettab8FindStep(&s->fs) : zsettab5FindStep(&s->fs);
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
    uint32_t found;
    if (isPtr8(zs->tab)) {
        found = zsettab8FindBatch(t8(zs->tab), n, hashes, keys, h);
        for (int i = 0; i < n; i++)
            if (found & (1u << i)) items[i] = decode8(h[i]);
    } else {
        found = zsettab5FindBatch(t5(zs->tab), n, hashes, keys, h);
        for (int i = 0; i < n; i++)
            if (found & (1u << i)) items[i] = decode5(h[i]);
    }
    return found;
}

void zsetTableAddHashed(zset *zs, const OrderedIndexItem *item, uint64_t hash) {
    if (!isPtr8(zs->tab)) {
        uint64_t h;
        if (encode5New(item, &h)) {
            zsettab5Add(t5(zs->tab), hash, h);
            return;
        }
        convertToPtr8(zs, NULL, NULL, NULL, 0);
    }
    zsettab8Add(t8(zs->tab), hash, encode8(item));
}

void zsetTableAdd(zset *zs, const OrderedIndexItem *item) {
    zsetTableAddHashed(zs, item, itemHash(item));
}

OrderedIndexItem *zsetTableDelete(zset *zs, const char *ele, size_t len) {
    lookupKey k = {ele, len};
    uint64_t hash = zsetHash(ele, len);
    uint64_t h;
    if (isPtr8(zs->tab)) {
        if (!zsettab8Delete(t8(zs->tab), hash, &k, &h)) return NULL;
        return decode8(h);
    }
    if (!zsettab5Delete(t5(zs->tab), hash, &k, &h)) return NULL;
    return decode5(h);
}

void zsetTableDeleteItem(zset *zs, const OrderedIndexItem *item) {
    uint64_t hash = itemHash(item);
    bool ok;
    if (isPtr8(zs->tab)) {
        ok = zsettab8DeleteHandle(t8(zs->tab), hash, encode8(item));
    } else {
        uint64_t h;
        ok = encode5(item, &h) && zsettab5DeleteHandle(t5(zs->tab), hash, h);
    }
    serverAssert(ok);
}

/* One record moved: rewrite its entry. Matches the entry by old handle (a
 * value; the old bytes may be gone) and hashes the new record. */
long long zset_table_rewrites = 0;

void zsetTableMoved(const OrderedIndexItem *old_item, const OrderedIndexItem *new_item, void *privdata) {
    zset *zs = privdata;
    zset_table_rewrites++;
    uint64_t hash = itemHash(new_item);
    bool ok;
    if (!isPtr8(zs->tab)) {
        uint64_t oh, nh;
        ok = encode5(old_item, &oh);
        serverAssert(ok);
        if (encode5New(new_item, &nh)) {
            ok = zsettab5Replace(t5(zs->tab), hash, oh, nh);
            serverAssert(ok);
            return;
        }
        convertToPtr8(zs, &hash, &old_item, &new_item, 1);
        return;
    }
    ok = zsettab8Replace(t8(zs->tab), hash, encode8(old_item), encode8(new_item));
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
    bool w5 = !isPtr8(zs->tab);
    for (int i = 0; i < n; i++) {
        hashes[i] = itemHash(new_items[i]);
        if (w5) {
            zsettab5PrefetchHash(t5(zs->tab), hashes[i]);
        } else {
            zsettab8PrefetchHash(t8(zs->tab), hashes[i]);
        }
    }
    if (w5) {
        bool all = true;
        if (n > 1 && new_encode_fail_countdown == 0) {
            /* All records of a batch come from one leaf block and go to one block, so the
             * window of the first record serves the batch; a record outside it (never for a
             * block inside one 1 GB window) takes the general path. */
            uint64_t ow, nw;
            bool ok = encode5(old_items[0], &oh[0]);
            serverAssert(ok);
            all = encode5New(new_items[0], &nh[0]);
            ow = oh[0] >> WIN_BITS;
            nw = nh[0] >> WIN_BITS;
            for (int i = 1; all && i < n; i++) {
                uintptr_t a = (uintptr_t)old_items[i], b = (uintptr_t)new_items[i];
                if (likely((a >> WIN_BITS) == win_key[ow] && (b >> WIN_BITS) == win_key[nw])) {
                    oh[i] = (ow << WIN_BITS) | (a & WIN_MASK);
                    nh[i] = (nw << WIN_BITS) | (b & WIN_MASK);
                } else {
                    ok = encode5(old_items[i], &oh[i]);
                    serverAssert(ok);
                    if (!encode5New(new_items[i], &nh[i])) all = false;
                }
            }
        } else {
            for (int i = 0; i < n; i++) {
                bool ok = encode5(old_items[i], &oh[i]);
                serverAssert(ok);
                if (all && !encode5New(new_items[i], &nh[i])) all = false;
            }
        }
        if (!all) {
            convertToPtr8(zs, hashes, old_items, new_items, n);
            return;
        }
        bool ok = zsettab5ReplaceBatch(t5(zs->tab), n, hashes, oh, nh);
        serverAssert(ok);
        return;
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

static void scanFn5(void *privdata, uint64_t h) {
    scanCtx *c = privdata;
    c->fn(c->privdata, decode5(h));
}
static void scanFn8(void *privdata, uint64_t h) {
    scanCtx *c = privdata;
    c->fn(c->privdata, decode8(h));
}

/* The rehash is paused for the call, as hashtableScan does: a callback that deletes or updates
 * members (module ScanKey) must not move entries or free a bucket array under the emit loop (a
 * resize that starts inside the callback only allocates the new table).
 * A WIN5 table can still be rebuilt as PTR8 by a callback that adds members (the add can move
 * records to a block outside the windows): the guard keeps the old table alive until the scan
 * returns, the rebuild stops the running Scan call (zsettabScanStop: nothing more is emitted and no
 * record is read through a stale entry), and the same call runs again on the new table from the
 * cursor it started with. Members emitted before the rebuild may come out twice, which SCAN allows. */
unsigned long zsetTableScan(zset *zs, unsigned long cursor, zsetTableScanFn fn, void *privdata) {
    zsetTable *t = zs->tab;
    scanCtx c = {fn, privdata};
    if (isPtr8(t)) {
        zsettab8PauseRehashing(t8(t));
        cursor = zsettab8Scan(t8(t), cursor, scanFn8, &c);
        zsettab8ResumeRehashing(t8(t));
        return cursor;
    }
    scanGuard g = {t5(t), false, scan_top};
    scan_top = &g;
    zsettab5PauseRehashing(g.src);
    unsigned long next = zsettab5Scan(g.src, cursor, scanFn5, &c);
    scan_top = g.up;
    /* The scan's pauses stayed with src when it was rebuilt (convertToPtr8), so the resume balances. */
    zsettab5ResumeRehashing(g.src);
    if (!g.converted) return next;
    /* The outermost scan still reading src frees it. */
    bool outer_reads_src = false;
    for (scanGuard *o = g.up; o; o = o->up) {
        if (o->src == g.src) outer_reads_src = true;
    }
    if (!outer_reads_src) zsettab5Release(g.src);
    return zsetTableScan(zs, cursor, fn, privdata);
}

bool zsetTableFairRandom(zsetTable *t, OrderedIndexItem **item) {
    uint64_t h;
    if (isPtr8(t)) {
        if (!zsettab8FairRandom(t8(t), &h)) return false;
        *item = decode8(h);
        return true;
    }
    if (!zsettab5FairRandom(t5(t), &h)) return false;
    *item = decode5(h);
    return true;
}

static void zsetTableRehashListMoved(void *old_tagged, void *new_tagged);

void zsetTableDefrag(zset *zs, void *(*defragfn)(void *)) {
    /* The table struct itself may move: the rehash list refers to it by pointer. */
    if (isPtr8(zs->tab)) {
        zsettab8 *p = t8(zs->tab);
        zsettab8 *np = defragfn(p);
        if (np) {
            zsetTableRehashListMoved(wrap8(p), wrap8(np));
            p = np;
        }
        zsettab8Defrag(p, defragfn);
        zs->tab = wrap8(p);
    } else {
        zsettab5 *p = t5(zs->tab);
        zsettab5 *np = defragfn(p);
        if (np) {
            zsetTableRehashListMoved(p, np);
            p = np;
        }
        zsettab5Defrag(p, defragfn);
        zs->tab = (zsetTable *)p;
    }
}

void zsetTableDismiss(zsetTable *t) {
    if (isPtr8(t))
        zsettab8Dismiss(t8(t));
    else
        zsettab5Dismiss(t5(t));
}

void zsetTablePauseRehashing(zsetTable *t) {
    if (isPtr8(t))
        zsettab8PauseRehashing(t8(t));
    else
        zsettab5PauseRehashing(t5(t));
}

void zsetTableResumeRehashing(zsetTable *t) {
    if (isPtr8(t))
        zsettab8ResumeRehashing(t8(t));
    else
        zsettab5ResumeRehashing(t5(t));
}

void zsetTablePauseAutoShrink(zset *zs) {
    if (isPtr8(zs->tab))
        zsettab8PauseAutoShrink(t8(zs->tab));
    else
        zsettab5PauseAutoShrink(t5(zs->tab));
}

void zsetTableResumeAutoShrink(zset *zs) {
    if (isPtr8(zs->tab))
        zsettab8ResumeAutoShrink(t8(zs->tab));
    else
        zsettab5ResumeAutoShrink(t5(zs->tab));
}

bool zsetTableRehashSteps(zsetTable *t, int steps) {
    return isPtr8(t) ? zsettab8RehashSteps(t8(t), steps) : zsettab5RehashSteps(t5(t), steps);
}

bool zsetTableValidate(zsetTable *t) {
    return isPtr8(t) ? zsettab8Validate(t8(t)) : zsettab5Validate(t5(t));
}

static void zsetTableAsyncFree(void (*job)(void **args), void *arg) {
    bioCreateLazyFreeJob(job, 1, arg);
}

/* Tables with a running incremental rehash are kept in a list and serverCron moves them
 * forward (zsetTableIncrementalRehash), as databasesCron does for the keyspace, so client
 * commands do not carry the whole rehash of a big table (4 buckets, about 40 entries, per
 * command otherwise). A table leaves the list when its rehash ends or it is emptied or
 * released. The list is a process-wide adlist; each table keeps its own node
 * (zsettabXSetRehashNode), so joining and leaving are O(1).
 *
 * The list belongs to the main thread, like the kvstore's list of rehashing hashtables: no
 * other thread touches it, and zsetTableRehashState asserts that. A zset freed in the bio
 * lazy-free thread (UNLINK, FLUSHALL ASYNC, lazyfree-lazy-*) is taken out of the list on the
 * main thread first: freeObjAsync calls zsetTableUnlistRehash for the object it hands over,
 * emptyDbAsync calls zsetTableUnlistAllRehash before it hands over the whole keyspace. The
 * release path (zsettabXEmpty) calls the hook only for a table that still has a node, so a
 * listed table released off the main thread hits the assert instead of racing. A live table
 * that was unlisted by emptyDbAsync (it lives in another db) joins again at its next
 * operation (rehashOnOp) and its rehash is finished by its own operations until then. */
static list *rehashing_tables = NULL;

static inline void *rehashNodeOf(void *table, int width) {
    return width == 8 ? zsettab8RehashNode(table) : zsettab5RehashNode(table);
}

static inline void setRehashNodeOf(void *table, int width, void *node) {
    if (width == 8)
        zsettab8SetRehashNode(table, node);
    else
        zsettab5SetRehashNode(table, node);
}

static void zsetTableRehashState(void *table, int width, int starting) {
    serverAssert(pthread_equal(pthread_self(), server.main_thread_id));
    if (!rehashing_tables) rehashing_tables = listCreate();
    void *tagged = width == 8 ? (void *)wrap8(table) : table;
    if (starting) {
        serverAssert(rehashNodeOf(table, width) == NULL);
        listAddNodeTail(rehashing_tables, tagged);
        setRehashNodeOf(table, width, listLast(rehashing_tables));
    } else {
        listNode *ln = rehashNodeOf(table, width);
        if (ln) {
            serverAssert(listNodeValue(ln) == tagged);
            listDelNode(rehashing_tables, ln);
            setRehashNodeOf(table, width, NULL);
        }
    }
}

/* Main thread, before the zset is handed to the lazy-free thread. */
void zsetTableUnlistRehash(zset *zs) {
    if (isPtr8(zs->tab))
        zsetTableRehashState(t8(zs->tab), 8, 0);
    else
        zsetTableRehashState(t5(zs->tab), 5, 0);
}

/* Main thread, before a whole keyspace is handed to the lazy-free thread: every listed table
 * leaves the list (the ones that stay alive join again at their next operation). */
void zsetTableUnlistAllRehash(void) {
    serverAssert(pthread_equal(pthread_self(), server.main_thread_id));
    if (!rehashing_tables) return;
    listNode *ln;
    while ((ln = listFirst(rehashing_tables)) != NULL) {
        void *tagged = listNodeValue(ln);
        if ((uintptr_t)tagged & 1)
            zsettab8SetRehashNode(t8((zsetTable *)tagged), NULL);
        else
            zsettab5SetRehashNode((zsettab5 *)tagged, NULL);
        listDelNode(rehashing_tables, ln);
    }
}

/* Active defrag reallocated a table struct that may be in the list (the old pointer is freed
 * already; it is only compared, never read). The node follows the struct, or the cron walk
 * would step the freed struct until the rehash ends. The moved struct carries its node pointer. */
static void zsetTableRehashListMoved(void *old_tagged, void *new_tagged) {
    listNode *ln = ((uintptr_t)new_tagged & 1) ? zsettab8RehashNode(t8((zsetTable *)new_tagged)) : zsettab5RehashNode((zsettab5 *)new_tagged);
    if (ln) {
        serverAssert(listNodeValue(ln) == old_tagged);
        listNodeValue(ln) = new_tagged;
    }
}

uint64_t zsetTableIncrementalRehash(uint64_t threshold_us) {
    if (!rehashing_tables || listLength(rehashing_tables) == 0) return 0;
    monotime timer;
    elapsedStart(&timer);
    uint64_t elapsed_us = 0;
    listNode *ln = listFirst(rehashing_tables);
    while (ln) {
        listNode *next = listNextNode(ln);
        zsetTable *t = listNodeValue(ln);
        /* 16 home buckets (about 130 entries, about 20 us) per step, then check the clock. A paused table
         * (a background iteration holds entries) is skipped; it stays in the list. */
        for (;;) {
            bool more = isPtr8(t) ? zsettab8RehashStepsIfUnpaused(t8(t), 16) : zsettab5RehashStepsIfUnpaused(t5(t), 16);
            elapsed_us = elapsedUs(timer);
            if (!more || elapsed_us >= threshold_us) break;
        }
        /* finishRehash removed the node when the rehash ended: do not touch ln afterwards. */
        if (elapsed_us >= threshold_us) break;
        ln = next;
    }
    return elapsed_us;
}

void zsetTableSetResizePolicy(int policy) {
    zsettabResizePolicy = policy;
}

void zsetTableInitAsyncFree(void) {
    zsettabAsyncFreeHook = zsetTableAsyncFree;
    zsettabRehashStateHook = zsetTableRehashState;
}
