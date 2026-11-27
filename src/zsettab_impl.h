/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Compact hash table for sorted sets. See zsettab.h for the design.
 *
 * Bucket, 64 bytes (SLOTS = 10 for 5 byte entries, 6 for 8 byte entries):
 *
 *     4 bytes meta   SLOTS x 1 byte fragment   SLOTS x entry
 *
 * meta bits 0..23: two bits per slot, 0 = empty, 1 = the entry's home is this
 * bucket, 2 = its home is the previous bucket, 3 = its home is two buckets
 * back. Bit 24: some entry of this home lives in the next bucket. Bit 25: some
 * lives in the bucket after that. Bits 26..31: how many entries of this home
 * live in the spill table (sticky at 63).
 *
 * A table has two spare buckets after the last one, so that entries homed in
 * the last buckets can overflow without wrapping. An entry that finds no room
 * in its three buckets goes to the spill table, a small table of the same
 * kind (about 1/24 of the buckets) indexed by the same 32 key bits, so a scan
 * finds the spilled entries of a home bucket in the few spill buckets that
 * cover its key range. */

/* This file is the table implementation, compiled once per entry width by
 * zsettab5.c (5 byte handles) and zsettab8.c (8 byte). The including file
 * defines ZT_W; the public names come from ZT_NAME() (zsettab_names.h).
 * Entries are opaque uint64_t handles; the table stores the low ZT_W bytes of
 * each. */
#if !defined(ZT_W) || (ZT_W != 5 && ZT_W != 8)
#error "define ZT_W (5 or 8) before including zsettab_impl.h"
#endif
#include "fmacros.h"
#include "config.h"
#include "zsettab.h"
#include "zsettab_names.h"
#include "zmalloc.h"
#include "mt19937-64.h"

#include <assert.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>

#if defined(ZSETTAB_FORCE_SCALAR)
/* test build: portable fragment compare only */
#elif defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#define ZT_NEON 1
#elif defined(__SSE2__)
#include <emmintrin.h>
#define ZT_SSE2 1
#endif

#if ZT_W == 5
#define SLOTS 10
#else
#define SLOTS 6
#endif
#define SLOT_BITS_MASK ((1u << (2 * SLOTS)) - 1)
#define EVEN_BITS (0x555555u & SLOT_BITS_MASK)
typedef ZT_HANDLE zt_h;
#define F1 (1u << 24)
#define F2 (1u << 25)
#define SPILL_SHIFT 26
#define SPILL_STICKY 63
#define SPILL_RATIO 24
#define FINE_FROM_SC 10 /* size classes 0..10 are powers of two (4..4096 buckets allocated) */
#define FILL_LOW_PERCENT 20
#define STASH_SOFT_LIMIT 8
#define FINE_REHASH_STEPS 4 /* rehash steps (home buckets) per operation above FINE_FROM_SC */
#define MAX_SC 84

/* Fill (percent of the slots) at which a table grows. The 5 byte width (10 slots per bucket) overflows
 * more at the same fill, so it grows earlier; 80 measured best for memory with the fine size classes. */
#if ZT_W == 5
#define FILL_HIGH_PERCENT 80
#else
#define FILL_HIGH_PERCENT 85
#endif

#if ZT_W == 5
/* 4 B meta, 10 fragments, 10 x 5 B entries (low 40 bits of the handle). */
typedef struct bucket {
    uint32_t meta;
    uint8_t frag[SLOTS];
    uint8_t ent5[SLOTS * 5];
} bucket;
static inline zt_h entGet5(const bucket *b, int k) {
    uint32_t lo;
    memcpy(&lo, b->ent5 + 5 * k, 4);
    return (zt_h)lo | ((zt_h)b->ent5[5 * k + 4] << 32);
}
static inline void entSet5(bucket *b, int k, zt_h v) {
    uint32_t lo = (uint32_t)v;
    memcpy(b->ent5 + 5 * k, &lo, 4);
    b->ent5[5 * k + 4] = (uint8_t)(v >> 32);
}
#define ENT_GET(b, k) entGet5((b), (k))
#define ENT_SET(b, k, v) entSet5((b), (k), (v))
#else
/* 4 B meta, 6 fragments, 6 B padding, 6 x 8 B entries. */
typedef struct bucket {
    uint32_t meta;
    uint8_t frag[SLOTS];
    uint8_t pad[6];
    uint64_t ent[SLOTS];
} bucket;
#define ENT_GET(b, k) ((b)->ent[k])
#define ENT_SET(b, k, v) ((b)->ent[k] = (v))
#endif

_Static_assert(sizeof(bucket) == 64, "bucket must be one cache line");

typedef struct stashEntry {
    uint64_t hash;
    zt_h handle;
} stashEntry;

typedef struct ztable {
    bucket *b;       /* nb + 2 buckets, or NULL */
    uint32_t nb;     /* number of home buckets */
    int sc;          /* size class */
    size_t used;     /* entries, including those in the spill table */
    uint32_t nstash; /* entries in the stash (spill tables only) */
    uint32_t cstash; /* stash capacity */
    stashEntry *stash;
    struct ztable *spill; /* overflow table, allocated on first use */
    bool is_spill;
} ztable;

struct ZT_T {
    const ZT_TYPE *type;
    void *ctx;
    ztable t[2];
    long rehash_idx;  /* -1 when not rehashing; else next home bucket of t[0] to move to t[1] */
    int pause_rehash; /* > 0: no incremental rehash steps (a background reader holds entries) */
    int pause_shrink; /* > 0: deletes start no shrink (a command deleting many entries holds it) */
    bool scan_stop;   /* ScanStop was called inside a running Scan: emit nothing more, read no record */
    void *rehash_node; /* the hook owner's list node for this table while it rehashes, else NULL */
};

/* ---------- sizes ---------- */

/* Number of buckets allocated for a size class. Two of them are the spare buckets
 * after the home buckets, so a class with 4 buckets has 2 homes. Allocation sizes
 * are powers of two up to 4096 so that they fit the allocator's size classes. */
static uint64_t classBuckets(int sc) {
    if (sc <= FINE_FROM_SC) return (uint64_t)4 << sc;
    int k = sc - FINE_FROM_SC - 1;
    return (uint64_t)(5 + (k & 3)) << (10 + (k >> 2));
}

/* Smallest class that holds n entries at the high fill limit. */
static int classFor(size_t n) {
    int sc = 0;
    while (sc < MAX_SC && (classBuckets(sc) - 2) * SLOTS * FILL_HIGH_PERCENT / 100 < n) sc++;
    return sc;
}

/* Smallest class with at least nb buckets. */
static int classForBuckets(uint64_t nb) {
    int sc = 0;
    while (sc < MAX_SC && classBuckets(sc) - 2 < nb) sc++;
    return sc;
}

static inline uint32_t homeIndex(const ztable *tb, uint64_t hash) {
    return (uint32_t)(((uint64_t)(uint32_t)hash * tb->nb) >> 32);
}

static inline uint8_t fragOf(uint64_t hash) {
    return (uint8_t)(hash >> 56);
}

/* First key of bucket i, that is ceil(i * 2^32 / nb). */
static inline uint64_t bucketStart(uint32_t nb, uint64_t i) {
    return ((i << 32) + nb - 1) / nb;
}

/* ---------- bucket primitives ---------- */

static inline unsigned slotCode(const bucket *b, int k) {
    return (b->meta >> (2 * k)) & 3;
}

static inline void setSlotCode(bucket *b, int k, unsigned code) {
    b->meta = (b->meta & ~(3u << (2 * k))) | (code << (2 * k));
}

static inline bool over1(const bucket *b) {
    return b->meta & F1;
}

static inline bool over2(const bucket *b) {
    return b->meta & F2;
}

static inline unsigned spillCount(const bucket *b) {
    return b->meta >> SPILL_SHIFT;
}

static inline void spillCountInc(bucket *b) {
    if (spillCount(b) < SPILL_STICKY) b->meta += 1u << SPILL_SHIFT;
}

static inline void spillCountDec(bucket *b) {
    unsigned c = spillCount(b);
    if (c > 0 && c < SPILL_STICKY) b->meta -= 1u << SPILL_SHIFT;
}

/* Mask of the slots whose fragment equals f: slot k is bit (k << FM_SHIFT). On NEON the
 * mask has 4 bits per slot (narrowing shift, no horizontal add); elsewhere 1 bit per slot. */
#if defined(ZT_NEON)
#define FM_SHIFT 2
static inline uint64_t fragMask(const bucket *b, uint8_t f) {
    uint8x16_t eq = vceqq_u8(vld1q_u8(b->frag), vdupq_n_u8(f));
    uint64_t m = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(eq), 4)), 0);
    return m & (0x111111111111ull >> (4 * (12 - SLOTS))); /* lanes after the fragments belong to other fields */
}
#elif defined(ZT_SSE2)
#define FM_SHIFT 0
static inline uint64_t fragMask(const bucket *b, uint8_t f) {
    __m128i v = _mm_loadu_si128((const __m128i *)b->frag);
    return (unsigned)_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_set1_epi8((char)f))) & ((1u << SLOTS) - 1);
}
#else
#define FM_SHIFT 0
static inline uint64_t fragMask(const bucket *b, uint8_t f) {
    uint64_t m = 0;
    for (int k = 0; k < SLOTS; k++) m |= (uint64_t)(b->frag[k] == f) << k;
    return m;
}
#endif

/* Index of an empty slot, or -1. */
static inline int emptySlot(const bucket *b) {
    unsigned occupied = (b->meta | (b->meta >> 1)) & EVEN_BITS;
    unsigned empty = ~occupied & EVEN_BITS;
    return empty ? (__builtin_ctz(empty) >> 1) : -1;
}

/* Mask (bit 2k for slot k) of the slots with the given code. */
static inline unsigned codeMask(const bucket *b, unsigned code) {
    unsigned lo = b->meta & EVEN_BITS, hi = (b->meta >> 1) & EVEN_BITS;
    switch (code) {
    case 1: return lo & ~hi;
    case 2: return ~lo & hi & EVEN_BITS;
    default: return lo & hi;
    }
}

static inline void putSlot(bucket *b, int k, unsigned code, uint8_t f, zt_h handle) {
    b->frag[k] = f;
    ENT_SET(b, k, handle);
    setSlotCode(b, k, code);
}

/* ---------- stash (spill tables only) ---------- */

static void stashAdd(ztable *tb, uint64_t hash, zt_h handle) {
    if (tb->nstash == tb->cstash) {
        tb->cstash = tb->cstash ? tb->cstash * 2 : 8;
        tb->stash = zrealloc(tb->stash, tb->cstash * sizeof(stashEntry));
    }
    tb->stash[tb->nstash].hash = hash;
    tb->stash[tb->nstash].handle = handle;
    tb->nstash++;
}

static void stashRemoveAt(ztable *tb, uint32_t i) {
    tb->stash[i] = tb->stash[--tb->nstash];
    if (tb->nstash == 0) {
        zfree(tb->stash);
        tb->stash = NULL;
        tb->cstash = 0;
    }
}

/* ---------- table ---------- */

static void tableInit(ztable *tb) {
    memset(tb, 0, sizeof(*tb));
}

static void tableAlloc(ztable *tb, int sc) {
    tableInit(tb);
    tb->sc = sc;
    tb->nb = (uint32_t)classBuckets(sc) - 2;
    tb->b = zcalloc(((size_t)tb->nb + 2) * sizeof(bucket));
}

static void tableFree(ztable *tb) {
    if (tb->spill) {
        tableFree(tb->spill);
        zfree(tb->spill);
    }
    if (tb->b) zfree(tb->b);
    if (tb->stash) zfree(tb->stash);
    tableInit(tb);
}

static inline size_t tableSlots(const ztable *tb) {
    return (size_t)tb->nb * SLOTS;
}

static ztable *getSpill(ztable *tb) {
    if (!tb->spill) {
        tb->spill = zcalloc(sizeof(ztable));
        tableAlloc(tb->spill, classForBuckets((tb->nb + SPILL_RATIO - 1) / SPILL_RATIO));
        tb->spill->is_spill = true;
    }
    return tb->spill;
}

/* Stores an entry in its home bucket or one of the next two. Returns false if they are full. */
static bool tablePlaceWindow(ztable *tb, uint64_t hash, zt_h handle) {
    uint32_t i = homeIndex(tb, hash);
    uint8_t f = fragOf(hash);
    bucket *home = &tb->b[i];
    for (int d = 0; d < 3; d++) {
        bucket *b = home + d;
        int k = emptySlot(b);
        if (k < 0) continue;
        putSlot(b, k, d + 1, f, handle);
        if (d == 1) home->meta |= F1;
        if (d == 2) home->meta |= F2;
        return true;
    }
    return false;
}

/* Stores an entry: in its three buckets, else in the spill table, else (spill tables) in the stash.
 * Does not count it in tb->used. */
static void tablePlace(ztable *tb, uint64_t hash, zt_h handle) {
    if (tablePlaceWindow(tb, hash, handle)) return;
    if (tb->is_spill) {
        stashAdd(tb, hash, handle);
        return;
    }
    ztable *sp = getSpill(tb);
    tablePlace(sp, hash, handle);
    sp->used++;
    spillCountInc(&tb->b[homeIndex(tb, hash)]);
}

/* Where an entry lives. */
typedef struct slotRef {
    ztable *tb; /* the table holding it: the primary table or its spill table */
    bucket *b;  /* NULL if in the stash */
    int pos;    /* slot, or stash index */
    unsigned code;
} slotRef;

/* Finds an entry by key (handle is ignored) or by handle (key is ignored) in tb and its spill table. */
static bool tableLocate(ZT_T *t, ztable *tb, uint64_t hash, const void *key, zt_h handle, bool by_handle, slotRef *out) {
    const ZT_TYPE *type = t->type;
    uint32_t i = homeIndex(tb, hash);
    uint8_t f = fragOf(hash);
    bucket *home = &tb->b[i];
    if (over1(home)) valkey_prefetch(home + 1);
    if (over2(home)) valkey_prefetch(home + 2);
    for (unsigned d = 0; d < 3; d++) {
        if (d == 1 && !over1(home)) continue;
        if (d == 2 && !over2(home)) continue;
        bucket *b = home + d;
        uint64_t m = fragMask(b, f);
        while (m) {
            int k = __builtin_ctzll(m) >> FM_SHIFT;
            m &= m - 1;
            if (slotCode(b, k) != d + 1) continue;
            if (by_handle ? ENT_GET(b, k) == handle : type->keyEquals(t->ctx, ENT_GET(b, k), key)) {
                out->tb = tb;
                out->b = b;
                out->pos = k;
                out->code = d + 1;
                return true;
            }
        }
    }
    for (uint32_t s = 0; s < tb->nstash; s++) {
        if (tb->stash[s].hash != hash) continue;
        if (by_handle ? tb->stash[s].handle == handle : type->keyEquals(t->ctx, tb->stash[s].handle, key)) {
            out->tb = tb;
            out->b = NULL;
            out->pos = s;
            out->code = 0;
            return true;
        }
    }
    if (tb->spill && spillCount(home) > 0) return tableLocate(t, tb->spill, hash, key, handle, by_handle, out);
    return false;
}

static inline zt_h refHandle(const slotRef *r) {
    return r->b ? ENT_GET(r->b, r->pos) : r->tb->stash[r->pos].handle;
}

/* Removes the entry found by tableLocate in 'prim' (or its spill table). */
static void tableRemoveRef(ztable *prim, uint64_t hash, const slotRef *r) {
    ztable *tb = r->tb;
    if (r->b == NULL) {
        stashRemoveAt(tb, r->pos);
    } else {
        setSlotCode(r->b, r->pos, 0);
        bucket *home = &tb->b[homeIndex(tb, hash)];
        if (r->code == 2 && !codeMask(home + 1, 2)) home->meta &= ~F1;
        if (r->code == 3 && !codeMask(home + 2, 3)) home->meta &= ~F2;
    }
    tb->used--;
    if (tb != prim) {
        prim->used--;
        spillCountDec(&prim->b[homeIndex(prim, hash)]);
    }
}

/* Calls fn for the entries whose home is bucket i in the buckets of tb itself (not its spill table).
 * A scan callback may delete entries of this table (module ScanKey; the caller pauses the rehash, so
 * no bucket array is freed or moved), so a slot emptied by an earlier callback in this same bucket is
 * skipped: slotCode is re-read right before each call. The stash is walked from the end: a delete
 * (stashRemoveAt) moves the last stash entry into the hole, and from the end the moved entry is always
 * one this walk has passed, so no entry present for the whole scan is missed; a moved entry can come
 * out a second time (a duplicate, allowed by SCAN). A callback may delete several entries, so the
 * index is clamped to the new size after each call; entries a callback adds go to the end and are not
 * reached. */
static inline void tableEmitWindow(const ZT_T *t, const ztable *tb, uint32_t i, ZT_SCANFN fn, void *privdata) {
    const bucket *home = &tb->b[i];
    unsigned m = codeMask(home, 1);
    while (m && !t->scan_stop) {
        int k = __builtin_ctz(m) >> 1;
        m &= m - 1;
        if (slotCode(home, k) == 1) fn(privdata, ENT_GET(home, k));
    }
    for (unsigned d = 1; d <= 2 && !t->scan_stop; d++) {
        if (!(d == 1 ? over1(home) : over2(home))) continue;
        const bucket *b = home + d;
        m = codeMask(b, d + 1);
        while (m && !t->scan_stop) {
            int k = __builtin_ctz(m) >> 1;
            m &= m - 1;
            if (slotCode(b, k) == d + 1) fn(privdata, ENT_GET(b, k));
        }
    }
    for (uint32_t s = tb->nstash; s > 0 && !t->scan_stop;) {
        s--;
        if (homeIndex(tb, tb->stash[s].hash) == i) fn(privdata, tb->stash[s].handle);
        if (s > tb->nstash) s = tb->nstash;
    }
}

typedef struct spillFilter {
    ZT_T *t;
    const ztable *prim;
    uint32_t home;
    ZT_SCANFN fn;
    void *privdata;
} spillFilter;

static void spillFilterFn(void *p, zt_h handle) {
    spillFilter *f = p;
    if (f->t->scan_stop) return; /* the record behind the handle may be gone */
    uint64_t hash = f->t->type->hashHandle(f->t->ctx, handle);
    if (homeIndex(f->prim, hash) == f->home) f->fn(f->privdata, handle);
}

/* Calls fn for the spilled entries whose home in prim is bucket i. */
static void tableEmitSpill(ZT_T *t, const ztable *prim, uint32_t i, ZT_SCANFN fn, void *privdata) {
    const ztable *sp = prim->spill;
    spillFilter f = {t, prim, i, fn, privdata};
    uint64_t first = bucketStart(prim->nb, i), last = bucketStart(prim->nb, (uint64_t)i + 1) - 1;
    uint32_t j0 = (uint32_t)((first * sp->nb) >> 32), j1 = (uint32_t)((last * sp->nb) >> 32);
    for (uint32_t j = j0; j <= j1 && !t->scan_stop; j++) tableEmitWindow(t, sp, j, spillFilterFn, &f);
}

/* Calls fn for all entries whose home is bucket i. */
static inline void tableEmitHome(ZT_T *t, ztable *tb, uint32_t i, ZT_SCANFN fn, void *privdata) {
    tableEmitWindow(t, tb, i, fn, privdata);
    if (tb->spill && spillCount(&tb->b[i]) > 0 && !t->scan_stop) tableEmitSpill(t, tb, i, fn, privdata);
}

/* ---------- resize and rehash ---------- */

static inline bool isRehashing(const ZT_T *t) {
    return t->rehash_idx >= 0;
}

static void startResize(ZT_T *t, int sc) {
    assert(!isRehashing(t));
    if (t->t[0].b == NULL || t->t[0].used == 0) {
        tableFree(&t->t[0]);
        tableAlloc(&t->t[0], sc);
        return;
    }
    tableAlloc(&t->t[1], sc);
    t->rehash_idx = 0;
    if (zsettabRehashStateHook) zsettabRehashStateHook(t, ZT_W, 1);
}

static void spillFreeJob(void **args) {
    ztable *sp = args[0];
    tableFree(sp);
    zfree(sp);
}

static void finishRehash(ZT_T *t) {
    ztable *old = &t->t[0];
    if (old->spill && zsettabAsyncFreeHook && (size_t)old->spill->nb * sizeof(bucket) >= (1u << 20)) {
        ztable *sp = old->spill;
        old->spill = NULL;
        zsettabAsyncFreeHook(spillFreeJob, sp);
    }
    tableFree(&t->t[0]);
    t->t[0] = t->t[1];
    tableInit(&t->t[1]);
    t->rehash_idx = -1;
    if (zsettabRehashStateHook) zsettabRehashStateHook(t, ZT_W, 0);
}

typedef struct collector {
    zt_h local_handles[8 * SLOTS];
    uint64_t local_hashes[8 * SLOTS];
    zt_h *handles;
    uint64_t *hashes;
    int n, cap;
} collector;

static void collectorInit(collector *c) {
    c->handles = c->local_handles;
    c->hashes = c->local_hashes;
    c->n = 0;
    c->cap = 8 * SLOTS;
}

static void collectorAdd(collector *c, zt_h handle, uint64_t hash) {
    if (c->n == c->cap) {
        int ncap = c->cap * 2;
        zt_h *nh = zmalloc(ncap * sizeof(zt_h));
        uint64_t *nhash = zmalloc(ncap * sizeof(uint64_t));
        memcpy(nh, c->handles, c->n * sizeof(zt_h));
        memcpy(nhash, c->hashes, c->n * sizeof(uint64_t));
        if (c->handles != c->local_handles) {
            zfree(c->handles);
            zfree(c->hashes);
        }
        c->handles = nh;
        c->hashes = nhash;
        c->cap = ncap;
    }
    c->handles[c->n] = handle;
    c->hashes[c->n] = hash;
    c->n++;
}

static void collectorFree(collector *c) {
    if (c->handles != c->local_handles) {
        zfree(c->handles);
        zfree(c->hashes);
    }
}

static void collectSpillFn(void *p, zt_h handle) {
    collectorAdd((collector *)p, handle, 0);
}

/* Takes all entries whose home is bucket rehash_idx out of the old table:
 * the spilled ones (their hash is known) go to cs, the ones of the bucket
 * window (hash not computed yet) to cw. Advances rehash_idx. */
/* Gives the pages of already emptied old buckets back to the OS, 16 pages at a time, as the rehash cursor moves.
 * Buckets below rehash_idx are empty and never read again (their homes are served from t[1]). Without this the
 * whole old table is freed in one call when the rehash ends: that takes about 0.1 ms per MB (about 7 ms at 64 MB,
 * about 80 ms at 800 MB) and blocks the main thread. Same idea as dismissRehashedBucketsIfNeeded in hashtable.c. */
static inline void dismissRehashed(ZT_T *t) {
    static size_t page_size = 0;
    if (unlikely(page_size == 0)) page_size = (size_t)sysconf(_SC_PAGESIZE);
    size_t per = page_size / sizeof(bucket) * 16; /* buckets per call: a power of two */
    size_t idx = (size_t)t->rehash_idx;
    if (likely(idx & (per - 1))) return;
    char *start = (char *)(t->t[0].b + idx - per);
    start = (char *)((uintptr_t)start & ~(uintptr_t)(page_size - 1));
    if (start < (char *)t->t[0].b) return;
    zmadvise_dontneed_range(start, 16 * page_size);
}

static void rehashCollect(ZT_T *t, collector *cs, collector *cw) {
    ztable *o = &t->t[0];
    uint32_t r = (uint32_t)t->rehash_idx;
    bucket *home = &o->b[r];
    const ZT_TYPE *type = t->type;

    /* Spilled entries of this home first: remove them from the spill table one by one. */
    if (o->spill && spillCount(home) > 0) {
        collector sc;
        collectorInit(&sc);
        tableEmitSpill(t, o, r, collectSpillFn, &sc);
        if (type->prefetchHandle) {
            for (int j = 0; j < sc.n; j++) type->prefetchHandle(t->ctx, sc.handles[j]);
        }
        for (int j = 0; j < sc.n; j++) {
            uint64_t hash = type->hashHandle(t->ctx, sc.handles[j]);
            slotRef ref;
            bool found = tableLocate(t, o->spill, hash, NULL, sc.handles[j], true, &ref);
            assert(found);
            (void)found;
            tableRemoveRef(o, hash, &ref);
            collectorAdd(cs, sc.handles[j], hash);
        }
        collectorFree(&sc);
    }

    /* The window of the bucket. Earlier steps emptied the codes of other homes, so only own entries are left. */
    int before = cw->n;
    unsigned m = codeMask(home, 1);
    while (m) {
        int k = __builtin_ctz(m) >> 1;
        m &= m - 1;
        collectorAdd(cw, ENT_GET(home, k), 0);
    }
    for (unsigned d = 1; d <= 2; d++) {
        if (!(d == 1 ? over1(home) : over2(home))) continue;
        bucket *b = home + d;
        m = codeMask(b, d + 1);
        while (m) {
            int k = __builtin_ctz(m) >> 1;
            m &= m - 1;
            collectorAdd(cw, ENT_GET(b, k), 0);
            setSlotCode(b, k, 0);
        }
    }
    assert((home->meta & SLOT_BITS_MASK) == codeMask(home, 1));
    home->meta = 0;
    o->used -= cw->n - before;
    t->rehash_idx++;
    dismissRehashed(t);
}

/* Places the collected entries of one home bucket in the new table: all record
 * reads (for the hashes) first, then the writes. (Collecting several buckets
 * before placing them was measured slower: the extra pass cost more than the
 * overlapped misses saved.) */
static void rehashPlace(ZT_T *t, collector *cs, collector *cw) {
    ztable *n = &t->t[1];
    const ZT_TYPE *type = t->type;
    if (type->prefetchHandle) {
        for (int j = 0; j < cw->n; j++) type->prefetchHandle(t->ctx, cw->handles[j]);
    }
    for (int j = 0; j < cw->n; j++) cw->hashes[j] = type->hashHandle(t->ctx, cw->handles[j]);
    for (int j = 0; j < cs->n; j++) {
        tablePlace(n, cs->hashes[j], cs->handles[j]);
        n->used++;
    }
    for (int j = 0; j < cw->n; j++) {
        tablePlace(n, cw->hashes[j], cw->handles[j]);
        n->used++;
    }
    cs->n = 0;
    cw->n = 0;
}

static inline bool rehashDone(const ZT_T *t) {
    return t->t[0].used == 0 || (uint64_t)t->rehash_idx >= t->t[0].nb;
}

static bool rehashSteps(ZT_T *t, int steps) {
    if (!isRehashing(t)) return false;
    collector cs, cw;
    collectorInit(&cs);
    collectorInit(&cw);
    while (steps-- > 0 && !rehashDone(t)) {
        rehashCollect(t, &cs, &cw);
        rehashPlace(t, &cs, &cw);
    }
    collectorFree(&cs);
    collectorFree(&cw);
    if (rehashDone(t)) finishRehash(t);
    return isRehashing(t);
}

static inline int stepsFor(const ZT_T *t) {
    return t->t[0].sc > FINE_FROM_SC ? FINE_REHASH_STEPS : 1;
}

static inline void rehashOnOp(ZT_T *t) {
    if (isRehashing(t) && t->pause_rehash == 0) {
        rehashSteps(t, stepsFor(t));
        /* Unlisted while alive (emptyDbAsync of another db): join the list again. */
        if (isRehashing(t) && t->rehash_node == NULL && zsettabRehashStateHook) zsettabRehashStateHook(t, ZT_W, 1);
    }
}

static void growIfNeeded(ZT_T *t) {
    ztable *tb = &t->t[0];
    if (tb->b == NULL) {
        tableAlloc(tb, 0);
        return;
    }
    if (isRehashing(t)) return;
    if (zsettabResizePolicy == ZSETTAB_RESIZE_FORBID) return;
    int fill_high = zsettabResizePolicy == ZSETTAB_RESIZE_AVOID ? 95 : FILL_HIGH_PERCENT;
    bool full = (tb->used + 1) * 100 > tableSlots(tb) * fill_high;
    /* A big stash in a sparse table means many equal hash values; growing would not help. */
    bool stashed = tb->spill && tb->spill->nstash > STASH_SOFT_LIMIT && tb->used * 100 > tableSlots(tb) * 50;
    if (!full && !stashed) return;
    int sc = classFor(tb->used + 1);
    if (sc <= tb->sc) sc = tb->sc + 1;
    if (sc > MAX_SC) return;
    startResize(t, sc);
}

static void shrinkIfNeeded(ZT_T *t) {
    ztable *tb = &t->t[0];
    if (isRehashing(t) || t->pause_shrink > 0 || tb->b == NULL || tb->sc == 0) return;
    if (zsettabResizePolicy != ZSETTAB_RESIZE_ALLOW) return;
    if (tb->used * 100 >= tableSlots(tb) * FILL_LOW_PERCENT) return;
    int sc = classFor(tb->used);
    if (sc >= tb->sc) return;
    startResize(t, sc);
}

/* The table that new entries go to. */
static inline ztable *writeTable(ZT_T *t) {
    return isRehashing(t) ? &t->t[1] : &t->t[0];
}

/* ---------- public API ---------- */

ZT_T *ZT_NAME(Create)(const ZT_TYPE *type, void *ctx) {
    ZT_T *t = zcalloc(sizeof(*t));
    t->type = type;
    t->ctx = ctx;
    t->rehash_idx = -1;
    return t;
}

void ZT_NAME(Empty)(ZT_T *t) {
    /* A listed table leaves the hook owner's list (main thread only: a release in the lazy-free
     * thread is unlisted first, freeObjAsync / emptyDbAsync, so it never gets here with a node). */
    if (t->rehash_node) zsettabRehashStateHook(t, ZT_W, 0);
    tableFree(&t->t[0]);
    tableFree(&t->t[1]);
    t->rehash_idx = -1;
}

void ZT_NAME(Release)(ZT_T *t) {
    if (!t) return;
    ZT_NAME(Empty)
    (t);
    zfree(t);
}

size_t ZT_NAME(Size)(const ZT_T *t) {
    return t->t[0].used + t->t[1].used;
}

size_t ZT_NAME(Buckets)(const ZT_T *t) {
    return (t->t[0].b ? t->t[0].nb + 2 : 0) + (t->t[1].b ? t->t[1].nb + 2 : 0);
}

size_t ZT_NAME(SpillBuckets)(const ZT_T *t) {
    size_t n = 0;
    for (int i = 0; i < 2; i++) {
        if (t->t[i].spill) n += t->t[i].spill->nb;
    }
    return n;
}

size_t ZT_NAME(Spilled)(const ZT_T *t) {
    size_t n = 0;
    for (int i = 0; i < 2; i++) {
        if (t->t[i].spill) n += t->t[i].spill->used;
    }
    return n;
}

size_t ZT_NAME(StashSize)(const ZT_T *t) {
    size_t n = 0;
    for (int i = 0; i < 2; i++) {
        if (t->t[i].spill) n += t->t[i].spill->nstash;
    }
    return n;
}

static size_t tableMemUsage(const ztable *tb) {
    size_t m = 0;
    if (tb->b) m += zmalloc_usable_size(tb->b);
    if (tb->stash) m += zmalloc_usable_size(tb->stash);
    if (tb->spill) m += zmalloc_usable_size(tb->spill) + tableMemUsage(tb->spill);
    return m;
}

size_t ZT_NAME(MemUsage)(const ZT_T *t) {
    return sizeof(*t) + tableMemUsage(&t->t[0]) + tableMemUsage(&t->t[1]);
}

void ZT_NAME(PrefetchHash)(const ZT_T *t, uint64_t hash) {
    for (int i = 0; i < 2; i++) {
        const ztable *tb = &t->t[i];
        if (tb->b) valkey_prefetch(&tb->b[homeIndex(tb, hash)]);
    }
}

static void tableDismiss(ztable *tb) {
    if (tb->b) zmadvise_dontneed(tb->b, ((size_t)tb->nb + 2) * sizeof(bucket));
    if (tb->spill) tableDismiss(tb->spill);
}

/* Fork child: releases the bucket arrays to the OS. The table must not be used afterwards. */
void ZT_NAME(Dismiss)(ZT_T *t) {
    tableDismiss(&t->t[0]);
    tableDismiss(&t->t[1]);
}

void ZT_NAME(PauseAutoShrink)(ZT_T *t) {
    t->pause_shrink++;
}

void ZT_NAME(ResumeAutoShrink)(ZT_T *t) {
    assert(t->pause_shrink > 0);
    if (--t->pause_shrink == 0) shrinkIfNeeded(t);
}

void ZT_NAME(PauseRehashing)(ZT_T *t) {
    t->pause_rehash++;
    ZT_NAME(PauseAutoShrink)(t);
}

void ZT_NAME(ResumeRehashing)(ZT_T *t) {
    assert(t->pause_rehash > 0);
    t->pause_rehash--;
    ZT_NAME(ResumeAutoShrink)(t);
}

int ZT_NAME(RehashPaused)(const ZT_T *t) {
    return t->pause_rehash;
}

int ZT_NAME(ShrinkPaused)(const ZT_T *t) {
    return t->pause_shrink;
}

/* Sets both pause counts directly. Used when a table is rebuilt (WIN5 -> PTR8): the new table must
 * carry the pauses the old one held, so the matching resume still finds them. */
void ZT_NAME(RestorePauseState)(ZT_T *t, int rehash, int shrink) {
    t->pause_rehash = rehash;
    t->pause_shrink = shrink;
}

bool ZT_NAME(IsRehashing)(const ZT_T *t) {
    return isRehashing(t);
}

bool ZT_NAME(RehashSteps)(ZT_T *t, int steps) {
    return rehashSteps(t, steps);
}

bool ZT_NAME(RehashStepsIfUnpaused)(ZT_T *t, int steps) {
    if (t->pause_rehash > 0) return false;
    return rehashSteps(t, steps);
}

void ZT_NAME(SetRehashNode)(ZT_T *t, void *node) {
    t->rehash_node = node;
}

void *ZT_NAME(RehashNode)(const ZT_T *t) {
    return t->rehash_node;
}

bool ZT_NAME(Expand)(ZT_T *t, size_t n) {
    if (isRehashing(t)) rehashSteps(t, 1 << 30);
    int sc = classFor(n);
    if (t->t[0].b && sc <= t->t[0].sc) return false;
    if (sc > MAX_SC) return false;
    startResize(t, sc);
    return true;
}

void ZT_NAME(Add)(ZT_T *t, uint64_t hash, zt_h handle) {
    rehashOnOp(t);
    growIfNeeded(t);
    ztable *tb = writeTable(t);
    tablePlace(tb, hash, handle);
    tb->used++;
}

/* Calls tableLocate in the tables that may hold the key. */
static bool locate(ZT_T *t, uint64_t hash, const void *key, zt_h handle, bool by_handle, int *table, slotRef *ref) {
    for (int i = 0; i < 2; i++) {
        ztable *tb = &t->t[i];
        if (tb->b == NULL || tb->used == 0) continue;
        if (i == 0 && isRehashing(t) && homeIndex(tb, hash) < (uint64_t)t->rehash_idx) continue;
        if (tableLocate(t, tb, hash, key, handle, by_handle, ref)) {
            *table = i;
            return true;
        }
    }
    return false;
}

bool ZT_NAME(Find)(ZT_T *t, uint64_t hash, const void *key, zt_h *handle) {
    if (likely(t->rehash_idx < 0 && t->t[0].nb != 0)) {
        /* Fast path, one table: probe the home bucket only. Its flag bits and spill counter (meta
         * bits 24..31) say if the key can live elsewhere. The primary table has no stash. */
        const ztable *tb = &t->t[0];
        const bucket *home = &tb->b[homeIndex(tb, hash)];
        uint32_t meta = home->meta;
        uint64_t m = fragMask(home, fragOf(hash));
        while (m) {
            int k = __builtin_ctzll(m) >> FM_SHIFT;
            m &= m - 1;
            if (((meta >> (2 * k)) & 3) != 1) continue;
            if (t->type->keyEquals(t->ctx, ENT_GET(home, k), key)) {
                if (handle) *handle = ENT_GET(home, k);
                return true;
            }
        }
        if (likely((meta >> 24) == 0)) return false;
        /* shortcut: the slow path probes the home bucket again; only entries with overflow pay for it. */
    }
    rehashOnOp(t);
    int table;
    slotRef ref;
    if (!locate(t, hash, key, 0, false, &table, &ref)) return false;
    if (handle) *handle = refHandle(&ref);
    return true;
}

bool ZT_NAME(Delete)(ZT_T *t, uint64_t hash, const void *key, zt_h *handle) {
    rehashOnOp(t);
    int table;
    slotRef ref;
    if (!locate(t, hash, key, 0, false, &table, &ref)) return false;
    if (handle) *handle = refHandle(&ref);
    tableRemoveRef(&t->t[table], hash, &ref);
    shrinkIfNeeded(t);
    return true;
}

bool ZT_NAME(DeleteHandle)(ZT_T *t, uint64_t hash, zt_h handle) {
    rehashOnOp(t);
    int table;
    slotRef ref;
    if (!locate(t, hash, NULL, handle, true, &table, &ref)) return false;
    tableRemoveRef(&t->t[table], hash, &ref);
    shrinkIfNeeded(t);
    return true;
}

bool ZT_NAME(Replace)(ZT_T *t, uint64_t hash, zt_h old_handle, zt_h new_handle) {
    int table;
    slotRef ref;
    if (!locate(t, hash, NULL, old_handle, true, &table, &ref)) return false;
    if (ref.b)
        ENT_SET(ref.b, ref.pos, new_handle);
    else
        ref.tb->stash[ref.pos].handle = new_handle;
    return true;
}

/* The entry is usually in its home bucket, so probe that bucket inline first
 * (any live slot: handles are unique), then fall back to the full Replace. The
 * caller has prefetched the home buckets. */
bool ZT_NAME(ReplaceBatch)(ZT_T *t, int n, const uint64_t *hashes, const zt_h *old_handles, const zt_h *new_handles) {
    bool one = t->t[0].b != NULL;
    for (int i = 0; i < n; i++) {
        if (one) {
            /* While rehashing, homes below rehash_idx of t[0] were moved to t[1]. */
            const ztable *tb = &t->t[0];
            uint32_t hi = homeIndex(tb, hashes[i]);
            if (isRehashing(t) && hi < (uint64_t)t->rehash_idx) {
                tb = &t->t[1];
                hi = homeIndex(tb, hashes[i]);
            }
            bucket *b = &tb->b[hi];
            uint64_t m = fragMask(b, fragOf(hashes[i]));
            bool done = false;
            while (m) {
                int k = __builtin_ctzll(m) >> FM_SHIFT;
                m &= m - 1;
                if (slotCode(b, k) != 0 && ENT_GET(b, k) == old_handles[i]) {
                    ENT_SET(b, k, new_handles[i]);
                    done = true;
                    break;
                }
            }
            if (done) continue;
        }
        if (!ZT_NAME(Replace)(t, hashes[i], old_handles[i], new_handles[i])) return false;
    }
    return true;
}

/* ---------- batches ---------- */

/* ---------- incremental lookup (key prefetcher) ---------- */

typedef struct findState {
    ZT_T *t;
    const void *key;
    uint64_t hash;
    const bucket *b; /* bucket prefetched by the previous step */
    uint64_t m;      /* candidate slots of b still to look at (fragMask bits) */
    uint8_t phase;   /* FS_* */
    uint8_t table;   /* 0 or 1 */
    uint8_t d;       /* b = home + d */
} findState;
_Static_assert(sizeof(findState) <= sizeof(zsettabFindState), "zsettabFindState too small");
enum { FS_DONE = 0, FS_BUCKET = 1, FS_CHECK = 2 };

static const bucket *findHome(ZT_T *t, int table, uint64_t hash) {
    ztable *tb = &t->t[table];
    if (tb->b == NULL || tb->used == 0) return NULL;
    return &tb->b[homeIndex(tb, hash)];
}

void ZT_NAME(FindInit)(zsettabFindState *st, ZT_T *t, uint64_t hash, const void *key) {
    findState *s = (findState *)st;
    s->t = t;
    s->key = key;
    s->hash = hash;
    s->table = 0;
    s->d = 0;
    s->m = 0;
    /* While rehashing, a home below rehash_idx moved to the new table; the rest may be in either. */
    if (isRehashing(t) && homeIndex(&t->t[0], hash) < (uint64_t)t->rehash_idx) s->table = 1;
    s->b = findHome(t, s->table, hash);
    if (s->b == NULL) {
        s->phase = FS_DONE;
        return;
    }
    valkey_prefetch(s->b);
    s->phase = FS_BUCKET;
}

/* Moves s->b to the next bucket to look at: an overflow neighbour of the home
 * whose flag is set, then the other table's home while rehashing. */
static bool findNextBucket(findState *s) {
    const bucket *home = s->b - s->d;
    while (s->d < 2) {
        s->d++;
        if ((s->d == 1 && over1(home)) || (s->d == 2 && over2(home))) {
            s->b = home + s->d;
            return true;
        }
    }
    if (s->table == 0 && isRehashing(s->t)) {
        s->table = 1;
        s->d = 0;
        s->b = findHome(s->t, 1, s->hash);
        return s->b != NULL;
    }
    return false;
}

bool ZT_NAME(FindStep)(zsettabFindState *st) {
    findState *s = (findState *)st;
    const ZT_TYPE *type = s->t->type;
    if (s->phase == FS_DONE) return false;
    if (s->phase == FS_CHECK) {
        /* The candidate record is warm: compare, then go on with the rest of the bucket. */
        int k = __builtin_ctzll(s->m) >> FM_SHIFT;
        s->m &= s->m - 1;
        if (type->keyEquals(s->t->ctx, ENT_GET(s->b, k), s->key)) {
            s->phase = FS_DONE;
            return false;
        }
    } else {
        s->m = fragMask(s->b, fragOf(s->hash));
    }
    for (;;) {
        while (s->m) {
            int k = __builtin_ctzll(s->m) >> FM_SHIFT;
            if (slotCode(s->b, k) == (unsigned)s->d + 1) {
                if (type->prefetchHandle) type->prefetchHandle(s->t->ctx, ENT_GET(s->b, k));
                s->phase = FS_CHECK;
                return true;
            }
            s->m &= s->m - 1;
        }
        if (!findNextBucket(s)) {
            s->phase = FS_DONE;
            return false;
        }
        valkey_prefetch(s->b);
        s->phase = FS_BUCKET;
        return true;
    }
}

uint32_t ZT_NAME(FindBatch)(ZT_T *t, int n, const uint64_t *hashes, const void *const *keys, zt_h *handles) {
    assert(n <= ZSETTAB_BATCH_MAX);
    rehashOnOp(t);
    const ZT_TYPE *type = t->type;
    uint32_t found = 0;
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        if (tb->b == NULL || tb->used == 0) continue;
        uint32_t eligible = 0;
        /* Phase 1: fetch the home buckets. */
        for (int q = 0; q < n; q++) {
            if (found & (1u << q)) continue;
            uint32_t i = homeIndex(tb, hashes[q]);
            if (ti == 0 && isRehashing(t) && i < (uint64_t)t->rehash_idx) continue;
            eligible |= 1u << q;
            valkey_prefetch(&tb->b[i]);
        }
        /* Phase 2: collect candidates in the home buckets, fetch their records, fetch overflow buckets. */
        zt_h cand[ZSETTAB_BATCH_MAX][4];
        uint8_t ncand[ZSETTAB_BATCH_MAX] = {0};
        uint8_t overflow[ZSETTAB_BATCH_MAX] = {0};
        for (int q = 0; q < n; q++) {
            if (!(eligible & (1u << q))) continue;
            uint32_t i = homeIndex(tb, hashes[q]);
            bucket *home = &tb->b[i];
            uint64_t m = fragMask(home, fragOf(hashes[q]));
            while (m) {
                int k = __builtin_ctzll(m) >> FM_SHIFT;
                m &= m - 1;
                if (slotCode(home, k) != 1) continue;
                if (ncand[q] < 4) {
                    cand[q][ncand[q]++] = ENT_GET(home, k);
                    if (type->prefetchHandle) type->prefetchHandle(t->ctx, ENT_GET(home, k));
                } else if (type->keyEquals(t->ctx, ENT_GET(home, k), keys[q])) {
                    handles[q] = ENT_GET(home, k);
                    found |= 1u << q;
                    eligible &= ~(1u << q);
                    break;
                }
            }
            if (!(eligible & (1u << q))) continue;
            if (over1(home)) {
                valkey_prefetch(home + 1);
                overflow[q] |= 1;
            }
            if (over2(home)) {
                valkey_prefetch(home + 2);
                overflow[q] |= 2;
            }
        }
        /* Phase 3: candidates in the overflow buckets. */
        for (int q = 0; q < n; q++) {
            if (!(eligible & (1u << q)) || !overflow[q]) continue;
            bucket *home = &tb->b[homeIndex(tb, hashes[q])];
            for (unsigned d = 1; d <= 2; d++) {
                if (!(overflow[q] & d)) continue;
                bucket *b = home + d;
                uint64_t m = fragMask(b, fragOf(hashes[q]));
                while (m) {
                    int k = __builtin_ctzll(m) >> FM_SHIFT;
                    m &= m - 1;
                    if (slotCode(b, k) != d + 1) continue;
                    if (ncand[q] < 4) {
                        cand[q][ncand[q]++] = ENT_GET(b, k);
                        if (type->prefetchHandle) type->prefetchHandle(t->ctx, ENT_GET(b, k));
                    } else if (type->keyEquals(t->ctx, ENT_GET(b, k), keys[q])) {
                        handles[q] = ENT_GET(b, k);
                        found |= 1u << q;
                        eligible &= ~(1u << q);
                        break;
                    }
                }
                if (!(eligible & (1u << q))) break;
            }
        }
        /* Phase 4: compare keys; the rare spilled entries are looked up one by one. */
        for (int q = 0; q < n; q++) {
            if (!(eligible & (1u << q))) continue;
            for (int c = 0; c < ncand[q]; c++) {
                if (type->keyEquals(t->ctx, cand[q][c], keys[q])) {
                    handles[q] = cand[q][c];
                    found |= 1u << q;
                    break;
                }
            }
            if (!(found & (1u << q)) && tb->spill && spillCount(&tb->b[homeIndex(tb, hashes[q])]) > 0) {
                slotRef ref;
                if (tableLocate(t, tb->spill, hashes[q], keys[q], 0, false, &ref)) {
                    handles[q] = refHandle(&ref);
                    found |= 1u << q;
                }
            }
        }
    }
    return found;
}

int ZT_NAME(DeleteHandleBatch)(ZT_T *t, int n, const uint64_t *hashes, const zt_h *handles) {
    assert(n <= ZSETTAB_BATCH_MAX);
    rehashOnOp(t);
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        if (tb->b == NULL || tb->used == 0) continue;
        for (int q = 0; q < n; q++) valkey_prefetch(&tb->b[homeIndex(tb, hashes[q])]);
    }
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        if (tb->b == NULL || tb->used == 0) continue;
        for (int q = 0; q < n; q++) {
            bucket *home = &tb->b[homeIndex(tb, hashes[q])];
            if (over1(home)) valkey_prefetch(home + 1);
            if (over2(home)) valkey_prefetch(home + 2);
        }
    }
    int deleted = 0;
    for (int q = 0; q < n; q++) {
        int table;
        slotRef ref;
        if (!locate(t, hashes[q], NULL, handles[q], true, &table, &ref)) continue;
        tableRemoveRef(&t->t[table], hashes[q], &ref);
        deleted++;
    }
    shrinkIfNeeded(t);
    return deleted;
}

/* ---------- scan, random, defrag ---------- */

typedef struct rangeFilter {
    ZT_T *t;
    uint64_t lo, hi; /* pass the entries whose scan position (low 32 hash bits) is in [lo, hi) */
    ZT_SCANFN fn;
    void *privdata;
} rangeFilter;

static void rangeFilterFn(void *p, zt_h handle) {
    rangeFilter *f = p;
    if (f->t->scan_stop) return; /* the record behind the handle may be gone */
    uint64_t pos = (uint32_t)f->t->type->hashHandle(f->t->ctx, handle);
    if (pos >= f->lo && pos < f->hi) f->fn(f->privdata, handle);
}

/* The cursor is a position in the 32-bit hash space. One call emits the entries
 * of the range [cursor, next), where next is the nearest bucket end of the live
 * tables. With one table the range is exactly one home bucket. With two tables
 * (rehash) the bucket ranges of the two tables do not line up, so the wide
 * bucket is emitted through a hash filter; without the filter its entries came
 * out once per narrow bucket it overlaps (2-3 times), and a WIN5 -> PTR8
 * rebuild built on this scan hit its size assert. The filter also covers a
 * cursor from a table layout that has gone (a rehash that finished between two
 * calls): an entry present for the whole scan comes out exactly once, an entry
 * added or deleted during the scan at most once, because every entry has one
 * fixed position and the ranges of the calls do not overlap. A callback that
 * deletes entries (module ScanKey) keeps this: a slot is re-checked before each
 * call and the stash is walked from its end (tableEmitWindow), so a delete can
 * repeat an entry of this call but never hide one. */
uint64_t ZT_NAME(Scan)(ZT_T *t, uint64_t cursor, ZT_SCANFN fn, void *privdata) {
    uint64_t c = (uint32_t)cursor;
    uint64_t next = (uint64_t)1 << 32;
    if (ZT_NAME(Size)(t) == 0) return 0;
    t->scan_stop = false;
    uint32_t idx[2];
    uint64_t start[2];
    bool present[2];
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        present[ti] = tb->b != NULL;
        if (!present[ti]) continue;
        idx[ti] = (uint32_t)((c * tb->nb) >> 32);
        start[ti] = bucketStart(tb->nb, idx[ti]);
        uint64_t end = bucketStart(tb->nb, (uint64_t)idx[ti] + 1);
        if (end < next) next = end;
    }
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        /* Only the tables that existed when the call started: a callback that adds entries (the
         * caller pauses the rehash, not the growth) can start a resize, and the new table then
         * holds only entries added during this call, which a scan need not emit. */
        if (!present[ti]) continue;
        if (ti == 0 && isRehashing(t) && idx[ti] < (uint64_t)t->rehash_idx) continue;
        if (start[ti] == c && bucketStart(tb->nb, (uint64_t)idx[ti] + 1) == next) {
            tableEmitHome(t, tb, idx[ti], fn, privdata);
        } else {
            rangeFilter f = {t, c, next, fn, privdata};
            tableEmitHome(t, tb, idx[ti], rangeFilterFn, &f);
        }
    }
    t->scan_stop = false;
    return next >= ((uint64_t)1 << 32) ? 0 : next;
}

/* Called from inside a Scan callback (through the owner of the table): the running Scan emits no more
 * entries and reads no more records, and returns a cursor the caller must not use. The owner uses it
 * when it replaced this table under the scan (the entries may now point at records that moved) and
 * restarts the call on the new table. */
void ZT_NAME(ScanStop)(ZT_T *t) {
    t->scan_stop = true;
}

/* Every live slot of tb and its stash, then the same for its spill table. */
static void tableForEach(const ztable *tb, ZT_SCANFN fn, void *privdata) {
    if (tb->b) {
        for (uint32_t j = 0; j < tb->nb + 2; j++) {
            const bucket *b = &tb->b[j];
            unsigned occupied = (b->meta | (b->meta >> 1)) & EVEN_BITS;
            while (occupied) {
                int k = __builtin_ctz(occupied) >> 1;
                occupied &= occupied - 1;
                fn(privdata, ENT_GET(b, k));
            }
        }
    }
    for (uint32_t s = 0; s < tb->nstash; s++) fn(privdata, tb->stash[s].handle);
    if (tb->spill) tableForEach(tb->spill, fn, privdata);
}

/* Unlike Scan, this reads no record: the WIN5 -> PTR8 rebuild runs while some
 * records are being moved and their old bytes may be gone. The buckets of the
 * old table below rehash_idx are empty, so a plain walk of both tables visits
 * each entry exactly once. */
void ZT_NAME(ForEach)(ZT_T *t, ZT_SCANFN fn, void *privdata) {
    tableForEach(&t->t[0], fn, privdata);
    tableForEach(&t->t[1], fn, privdata);
}

/* Picks an entry from the buckets of tb (not its spill table) by sampling runs of home buckets. */
static bool tableRandomWindow(ztable *tb, uint32_t lo, zt_h *handle) {
    uint32_t span = tb->nb - lo;
    uint32_t i = lo + (uint32_t)(genrand64_int64() % span);
    zt_h sample[64];
    int n = 0;
    for (uint32_t step = 0; step < span && n < 16; step++) {
        uint32_t j = lo + (i - lo + step) % span;
        const bucket *home = &tb->b[j];
        unsigned m = codeMask(home, 1);
        while (m && n < 60) {
            int k = __builtin_ctz(m) >> 1;
            m &= m - 1;
            sample[n++] = ENT_GET(home, k);
        }
        for (unsigned d = 1; d <= 2; d++) {
            if (!(d == 1 ? over1(home) : over2(home))) continue;
            const bucket *b = home + d;
            m = codeMask(b, d + 1);
            while (m && n < 60) {
                int k = __builtin_ctz(m) >> 1;
                m &= m - 1;
                sample[n++] = ENT_GET(b, k);
            }
        }
    }
    if (n == 0) return false;
    *handle = sample[genrand64_int64() % n];
    return true;
}

static bool tableRandom(ztable *tb, uint32_t lo, zt_h *handle) {
    if (tb->nstash && genrand64_int64() % (tb->used ? tb->used : 1) < tb->nstash) {
        *handle = tb->stash[genrand64_int64() % tb->nstash].handle;
        return true;
    }
    if (tb->spill && tb->spill->used && genrand64_int64() % tb->used < tb->spill->used) {
        if (tableRandom(tb->spill, 0, handle)) return true;
    }
    if (tableRandomWindow(tb, lo, handle)) return true;
    if (tb->nstash) {
        *handle = tb->stash[0].handle;
        return true;
    }
    return tb->spill ? tableRandom(tb->spill, 0, handle) : false;
}

bool ZT_NAME(FairRandom)(ZT_T *t, zt_h *handle) {
    size_t total = ZT_NAME(Size)(t);
    if (total == 0) return false;
    int ti = 0;
    if (isRehashing(t)) {
        /* Buckets before rehash_idx of the old table are empty; choose by entry count. */
        ti = (genrand64_int64() % total) < t->t[0].used ? 0 : 1;
    }
    uint32_t lo = (ti == 0 && isRehashing(t)) ? (uint32_t)t->rehash_idx : 0;
    return tableRandom(&t->t[ti], lo, handle);
}

static int defragTable(ztable *tb, void *(*defragfn)(void *)) {
    int moved = 0;
    if (tb->b) {
        void *p = defragfn(tb->b);
        if (p) {
            tb->b = p;
            moved++;
        }
    }
    if (tb->stash) {
        void *p = defragfn(tb->stash);
        if (p) {
            tb->stash = p;
            moved++;
        }
    }
    if (tb->spill) {
        void *p = defragfn(tb->spill);
        if (p) {
            tb->spill = p;
            moved++;
        }
        moved += defragTable(tb->spill, defragfn);
    }
    return moved;
}

int ZT_NAME(Defrag)(ZT_T *t, void *(*defragfn)(void *)) {
    return defragTable(&t->t[0], defragfn) + defragTable(&t->t[1], defragfn);
}

/* ---------- validation (tests) ---------- */

/* Checks the buckets and stash of tb (not its spill table) and sets *count to the number of entries in them. */
static bool validateWindow(ZT_T *t, ztable *tb, size_t *count) {
    *count = tb->nstash;
    for (uint32_t j = 0; j < tb->nb + 2; j++) {
        bucket *b = &tb->b[j];
        for (int k = 0; k < SLOTS; k++) {
            unsigned code = slotCode(b, k);
            if (code == 0) continue;
            (*count)++;
            uint64_t h = t->type->hashHandle(t->ctx, ENT_GET(b, k));
            uint32_t home = homeIndex(tb, h);
            if (home + (code - 1) != j) return false;
            if (fragOf(h) != b->frag[k]) return false;
        }
    }
    for (uint32_t i = 0; i < tb->nb; i++) {
        bool c1 = codeMask(&tb->b[i + 1], 2) != 0, c2 = codeMask(&tb->b[i + 2], 3) != 0;
        /* Slots with code 2 in bucket i + 1 have home i, so the flags are exact. */
        if (c1 != over1(&tb->b[i]) || c2 != over2(&tb->b[i])) return false;
    }
    for (uint32_t s = 0; s < tb->nstash; s++) {
        if (t->type->hashHandle(t->ctx, tb->stash[s].handle) != tb->stash[s].hash) return false;
    }
    return true;
}

bool ZT_NAME(Validate)(ZT_T *t) {
    for (int ti = 0; ti < 2; ti++) {
        ztable *tb = &t->t[ti];
        if (tb->b == NULL) {
            if (tb->used != 0) return false;
            continue;
        }
        size_t count;
        if (!validateWindow(t, tb, &count)) return false;
        if (tb->spill) {
            ztable *sp = tb->spill;
            size_t scount;
            if (!sp->is_spill || sp->spill != NULL) return false;
            if (!validateWindow(t, sp, &scount)) return false;
            if (scount != sp->used) return false;
            /* Spill counts per home bucket. */
            for (uint32_t i = 0; i < tb->nb; i++) {
                if (spillCount(&tb->b[i]) == 0) continue;
                if (sp->used == 0 && spillCount(&tb->b[i]) != SPILL_STICKY) return false;
            }
            size_t *per_home = zcalloc((size_t)tb->nb * sizeof(size_t));
            for (uint32_t j = 0; j < sp->nb + 2; j++) {
                for (int k = 0; k < SLOTS; k++) {
                    if (slotCode(&sp->b[j], k) == 0) continue;
                    per_home[homeIndex(tb, t->type->hashHandle(t->ctx, ENT_GET(&sp->b[j], k)))]++;
                }
            }
            for (uint32_t s = 0; s < sp->nstash; s++) per_home[homeIndex(tb, sp->stash[s].hash)]++;
            bool ok = true;
            for (uint32_t i = 0; i < tb->nb && ok; i++) {
                unsigned sc = spillCount(&tb->b[i]);
                if (sc != SPILL_STICKY && per_home[i] != sc) ok = false;
                if (sc == SPILL_STICKY && per_home[i] > 0 && false) ok = false;
                if (per_home[i] >= SPILL_STICKY && sc != SPILL_STICKY) ok = false;
            }
            zfree(per_home);
            if (!ok) return false;
            count += scount;
        } else {
            for (uint32_t i = 0; i < tb->nb; i++) {
                if (spillCount(&tb->b[i]) != 0) return false;
            }
        }
        if (count != tb->used) return false;
    }
    return true;
}
