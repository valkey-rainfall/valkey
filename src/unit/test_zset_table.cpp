/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The 5 and 8 byte widths of the compact table, and the zset table
 * (WIN5 / PTR8 entries) driven like t_zset.c over variable-leaf indexes. */

#include "generated_wrappers.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <mutex>
#include <thread>
#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

extern "C" {
#include "fmacros.h"
#include "server.h"
#include "ordered_index.h"
#include "zset_table.h"
#include "zsettab.h"
#include "zmalloc.h"
#include "mt19937-64.h"
}

namespace {

struct Rng {
    uint64_t s;
    explicit Rng(uint64_t seed) : s(seed * 0x9E3779B97F4A7C15ull + 1) {}
    uint64_t operator()() {
        s += 0x9E3779B97F4A7C15ull;
        uint64_t z = s;
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
        return z ^ (z >> 31);
    }
};

/* ---------- widths 5 and 8: differential against unordered_map ---------- */

/* Record store: handle -> key. Handles use the high bits the width keeps
 * (40 bits for 5 B, 64 for 8 B) so that entry packing is exercised. */
struct WStore {
    std::vector<uint64_t> keys;
    int width;
    uint64_t handleOf(size_t i) const {
        return width == 5 ? (((uint64_t)i << 14) | 0x2A5) : ((uint64_t)i | 0xA5C3000000000000ull);
    }
    size_t indexOf(uint64_t h) const {
        return width == 5 ? (size_t)(h >> 14) : (size_t)(h & 0xFFFFFFFFFFFFull);
    }
    static uint64_t hashKey(uint64_t k) {
        uint64_t x = k + 0x9E3779B97F4A7C15ull;
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ull;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebull;
        return x ^ (x >> 31);
    }
};

static uint64_t wHash(void *ctx, uint64_t h) {
    WStore *s = (WStore *)ctx;
    return WStore::hashKey(s->keys[s->indexOf(h)]);
}
static bool wEq(void *ctx, uint64_t h, const void *key) {
    WStore *s = (WStore *)ctx;
    return s->keys[s->indexOf(h)] == *(const uint64_t *)key;
}
static void wScan(void *priv, uint64_t h) {
    ((std::vector<uint64_t> *)priv)->push_back(h);
}

static const zsettab5Type kType5 = {wHash, wEq, nullptr};
static const zsettab8Type kType8 = {wHash, wEq, nullptr};

/* The same operations on either width (Z: zsettab5 or zsettab8 function names). */
#define WIDTH_DIFFERENTIAL(Z, TYPE, W)                                                                       \
    do {                                                                                                     \
        WStore st;                                                                                           \
        st.width = W;                                                                                        \
        auto *t = Z##Create(&TYPE, &st);                                                                     \
        std::unordered_map<uint64_t, uint64_t> ref; /* key -> handle */                                      \
        Rng rng(77 + W);                                                                                     \
        const uint64_t space = 40000;                                                                        \
        for (size_t op = 0; op < 400000; op++) {                                                             \
            uint64_t k = rng() % space;                                                                      \
            uint64_t hash = WStore::hashKey(k);                                                              \
            int what = (int)(rng() % 100);                                                                   \
            /* Phases: grow to the full key space, shrink, grow again. */                                    \
            bool shrinking = (op / 100000) % 2 == 1;                                                         \
            auto it = ref.find(k);                                                                           \
            if (what < (shrinking ? 25 : 55)) {                                                              \
                if (it == ref.end()) {                                                                       \
                    st.keys.push_back(k);                                                                    \
                    uint64_t h = st.handleOf(st.keys.size() - 1);                                            \
                    Z##Add(t, hash, h);                                                                      \
                    ref[k] = h;                                                                              \
                }                                                                                            \
            } else if (what < (shrinking ? 75 : 80)) {                                                       \
                uint64_t h = 0;                                                                              \
                bool f = Z##Delete(t, hash, &k, &h);                                                         \
                ASSERT_EQ(f, it != ref.end());                                                               \
                if (f) {                                                                                     \
                    ASSERT_EQ(h, it->second);                                                                \
                    ref.erase(it);                                                                           \
                }                                                                                            \
            } else if (what < 88) {                                                                          \
                if (it != ref.end()) {                                                                       \
                    /* The record moves: same key, new handle. */                                            \
                    st.keys.push_back(k);                                                                    \
                    uint64_t nh = st.handleOf(st.keys.size() - 1);                                           \
                    ASSERT_TRUE(Z##Replace(t, hash, it->second, nh));                                        \
                    it->second = nh;                                                                         \
                }                                                                                            \
            } else {                                                                                         \
                uint64_t h = 0;                                                                              \
                bool f = Z##Find(t, hash, &k, &h);                                                           \
                ASSERT_EQ(f, it != ref.end());                                                               \
                if (f) { ASSERT_EQ(h, it->second); }                                                           \
            }                                                                                                \
            if (op % 20000 == 0) {                                                                           \
                ASSERT_TRUE(Z##Validate(t)) << "op " << op;                                                  \
                ASSERT_EQ(Z##Size(t), ref.size());                                                           \
            }                                                                                                \
        }                                                                                                    \
        /* Batch find of 16. */                                                                              \
        for (int r = 0; r < 200; r++) {                                                                      \
            uint64_t ks[16], hs[16], out[16];                                                                \
            const void *kp[16];                                                                              \
            for (int i = 0; i < 16; i++) {                                                                   \
                ks[i] = rng() % space;                                                                       \
                hs[i] = WStore::hashKey(ks[i]);                                                              \
                kp[i] = &ks[i];                                                                              \
            }                                                                                                \
            uint32_t found = Z##FindBatch(t, 16, hs, kp, out);                                               \
            for (int i = 0; i < 16; i++) {                                                                   \
                auto f = ref.find(ks[i]);                                                                    \
                ASSERT_EQ((found >> i) & 1, f != ref.end() ? 1u : 0u);                                       \
                if (f != ref.end()) { ASSERT_EQ(out[i], f->second); }                                        \
            }                                                                                                \
        }                                                                                                    \
        /* Full scan returns every entry exactly once on a static table. */                                  \
        while (Z##IsRehashing(t)) Z##RehashSteps(t, 1000);                                                   \
        std::vector<uint64_t> seen;                                                                          \
        uint64_t cur = 0;                                                                                    \
        do {                                                                                                 \
            cur = Z##Scan(t, cur, wScan, &seen);                                                             \
        } while (cur);                                                                                       \
        std::sort(seen.begin(), seen.end());                                                                 \
        ASSERT_EQ(seen.size(), ref.size());                                                                  \
        ASSERT_TRUE(std::adjacent_find(seen.begin(), seen.end()) == seen.end());                             \
        for (auto &kv : ref) ASSERT_TRUE(std::binary_search(seen.begin(), seen.end(), kv.second));           \
        /* Fair random returns live entries. */                                                              \
        for (int r = 0; r < 1000; r++) {                                                                     \
            uint64_t h;                                                                                      \
            ASSERT_TRUE(Z##FairRandom(t, &h));                                                               \
            ASSERT_TRUE(std::binary_search(seen.begin(), seen.end(), h));                                    \
        }                                                                                                    \
        ASSERT_TRUE(Z##Validate(t));                                                                         \
        Z##Release(t);                                                                                       \
    } while (0)

TEST(ZsetTabWidth, differential5) {
    init_genrand64(5);
    WIDTH_DIFFERENTIAL(zsettab5, kType5, 5);
}

TEST(ZsetTabWidth, differential8) {
    init_genrand64(8);
    WIDTH_DIFFERENTIAL(zsettab8, kType8, 8);
}

/* 5 B buckets hold 10 entries, 8 B buckets 6: a table of n entries uses the
 * expected number of 64 B buckets (np2 sizes, fill limit 80 / 85 %). */
TEST(ZsetTabWidth, bucket_geometry) {
    WStore st5, st8;
    st5.width = 5;
    st8.width = 8;
    zsettab5 *a = zsettab5Create(&kType5, &st5);
    zsettab8 *b = zsettab8Create(&kType8, &st8);
    const size_t n = 100000;
    for (size_t i = 0; i < n; i++) {
        st5.keys.push_back(i);
        st8.keys.push_back(i);
        zsettab5Add(a, WStore::hashKey(i), st5.handleOf(i));
        zsettab8Add(b, WStore::hashKey(i), st8.handleOf(i));
    }
    while (zsettab5IsRehashing(a)) zsettab5RehashSteps(a, 1000);
    while (zsettab8IsRehashing(b)) zsettab8RehashSteps(b, 1000);
    /* Fill of the home slots is between the fill after a 25% step and the limit. */
    double f5 = (double)n / ((zsettab5Buckets(a) - 2) * 10.0);
    double f8 = (double)n / ((zsettab8Buckets(b) - 2) * 6.0);
    EXPECT_GT(f5, 0.55);
    EXPECT_LE(f5, 0.80);
    EXPECT_GT(f8, 0.55);
    EXPECT_LE(f8, 0.85);
    EXPECT_TRUE(zsettab5Validate(a));
    EXPECT_TRUE(zsettab8Validate(b));
    zsettab5Release(a);
    zsettab8Release(b);
}

/* ---------- zset table over a variable-leaf index ---------- */

static void *forceRelocate(void *ptr) {
    size_t sz = zmalloc_usable_size(ptr);
    void *newptr = zmalloc(sz);
    memcpy(newptr, ptr, sz);
    zfree(ptr);
    return newptr;
}

static std::string itemEle(const OrderedIndexItem *it) {
    const char *e;
    size_t l;
    orderedIndexItemGetElement(it, &e, &l);
    return std::string(e, l);
}

static void collectItem(void *priv, const OrderedIndexItem *item) {
    ((std::vector<const OrderedIndexItem *> *)priv)->push_back(item);
}

static void onDelete(const OrderedIndexItem *item, void *privdata) {
    zsetTableDeleteItem((zset *)privdata, item);
}

/* Every entry decodes to its record, every record is found by its element,
 * sizes agree, and the tree and the table pass their validators. */
static ::testing::AssertionResult zsetCheck(zset *zs, const std::map<std::string, double> &ref) {
    if (zsetTableSize(zs->tab) != ref.size() || orderedIndexLength(zs->oi) != ref.size())
        return ::testing::AssertionFailure() << "sizes table " << zsetTableSize(zs->tab) << " index " << orderedIndexLength(zs->oi) << " ref " << ref.size();
    char err[256];
    if (!orderedIndexVerifyIntegrity(zs->oi, err, sizeof(err))) return ::testing::AssertionFailure() << "index: " << err;
    if (!zsetTableValidate(zs->tab)) return ::testing::AssertionFailure() << "table validate";
    OrderedIndexIterator iter;
    orderedIndexInitIterator(&iter, zs->oi);
    OrderedIndexItem *it;
    size_t n = 0;
    while ((it = orderedIndexNext(&iter)) != NULL) {
        std::string e = itemEle(it);
        auto r = ref.find(e);
        if (r == ref.end()) return ::testing::AssertionFailure() << "record of an unknown element";
        double sc = orderedIndexItemGetScore(it);
        if (memcmp(&sc, &r->second, sizeof(double)) != 0) return ::testing::AssertionFailure() << "wrong score";
        OrderedIndexItem *f = zsetTableFind(zs, e.data(), e.size());
        if (f != it) return ::testing::AssertionFailure() << "table lookup of '" << e.substr(0, 20) << "' does not give its record";
        n++;
    }
    if (n != ref.size()) return ::testing::AssertionFailure() << "iterated " << n;
    return ::testing::AssertionSuccess();
}

static std::string member(uint32_t *seed) {
    /* 1..200 byte members: inline records and escaped long ones (> 127 B). */
    size_t len = 1 + rand_r(seed) % ((rand_r(seed) % 8) ? 60 : 200);
    std::string s(len, 'a');
    for (size_t i = 0; i < len; i++) s[i] = (char)('a' + rand_r(seed) % 26);
    return s;
}

enum Mode { MODE_WIN5, MODE_PTR8, MODE_CONVERT_AT_OP, MODE_FAIL_NEW_ENCODE };

static void runZsetWorkload(Mode mode, int ops, unsigned seed0) {
    int old = zsetTableSetForcePtr8(mode == MODE_PTR8);
    zset zsv;
    zset *zs = &zsv;
    zs->tab = zsetTableCreate();
    zs->oi = orderedIndexCreate();
    zsetAttachIndexHook(zs);
    ASSERT_EQ(zsetTableIsPtr8(zs->tab), mode == MODE_PTR8);
    if (mode == MODE_FAIL_NEW_ENCODE) zsetTableFailNewEncodeAfter(2500);
    std::map<std::string, double> ref;
    uint32_t seed = seed0;
    for (int op = 0; op < ops; op++) {
        if (mode == MODE_CONVERT_AT_OP && op == ops / 2) {
            zsetTableConvertToPtr8(zs);
            ASSERT_TRUE(zsetTableIsPtr8(zs->tab));
        }
        int t = rand_r(&seed) % 100;
        if (t < 45 || ref.size() < 50) {
            /* ZADD new or update, as zsetAdd does it. */
            std::string m = member(&seed);
            double score = (double)(rand_r(&seed) % 1000);
            OrderedIndexItem *old_node = zsetTableFind(zs, m.data(), m.size());
            if (old_node) {
                double cur = orderedIndexItemGetScore(old_node);
                if (memcmp(&cur, &score, sizeof(double)) != 0) orderedIndexUpdateScore(zs->oi, old_node, score);
            } else {
                OrderedIndexItem *nn = orderedIndexInsert(zs->oi, score, m.data(), m.size());
                zsetTableAdd(zs, nn);
            }
            ref[m] = score;
        } else if (t < 60) {
            /* ZINCRBY */
            auto it = ref.begin();
            std::advance(it, rand_r(&seed) % ref.size());
            OrderedIndexItem *node = zsetTableFind(zs, it->first.data(), it->first.size());
            ASSERT_NE(node, nullptr);
            double ns = it->second + 1 + rand_r(&seed) % 50;
            orderedIndexUpdateScore(zs->oi, node, ns);
            it->second = ns;
        } else if (t < 85) {
            /* ZREM */
            auto it = ref.begin();
            std::advance(it, rand_r(&seed) % ref.size());
            OrderedIndexItem *node = zsetTableDelete(zs, it->first.data(), it->first.size());
            ASSERT_NE(node, nullptr);
            orderedIndexDelete(zs->oi, node);
            ref.erase(it);
        } else if (t < 92) {
            /* ZPOPMIN / ZPOPMAX */
            bool first = rand_r(&seed) % 2;
            OrderedIndexItem *top = first ? orderedIndexGetFirst(zs->oi) : orderedIndexGetLast(zs->oi);
            std::string e = itemEle(top);
            zsetTableDeleteItem(zs, top);
            uint64_t buf[ORDERED_INDEX_ITEM_BUF_SIZE / sizeof(uint64_t)];
            OrderedIndexItem *p = first ? orderedIndexPopFirst(zs->oi, buf) : orderedIndexPopLast(zs->oi, buf);
            ASSERT_EQ(itemEle(p), e);
            orderedIndexItemRelease(p);
            ref.erase(e);
        } else {
            /* ZREMRANGEBYRANK */
            unsigned long len = orderedIndexLength(zs->oi);
            unsigned long s = rand_r(&seed) % len;
            unsigned long e = s + rand_r(&seed) % 20;
            if (e >= len) e = len - 1;
            std::vector<std::string> gone;
            for (unsigned long r = s; r <= e; r++) gone.push_back(itemEle(orderedIndexGetByIndex(zs->oi, r)));
            ASSERT_EQ(orderedIndexDeleteRangeByIndex(zs->oi, s, e, onDelete, zs), e - s + 1);
            for (auto &g : gone) ref.erase(g);
        }
        ASSERT_TRUE(zsetCheck(zs, ref)) << "after op " << op << " type " << t;
    }
    if (mode == MODE_CONVERT_AT_OP || mode == MODE_FAIL_NEW_ENCODE) {
        ASSERT_TRUE(zsetTableIsPtr8(zs->tab));
    }
    zsetTableFailNewEncodeAfter(0);

    /* ZSCAN: a full scan returns every element. */
    std::vector<const OrderedIndexItem *> got;
    unsigned long cursor = 0;
    do {
        cursor = zsetTableScan(zs, cursor, collectItem, &got);
    } while (cursor);
    std::set<std::string> names;
    for (auto *it : got) names.insert(itemEle(it));
    ASSERT_EQ(names.size(), ref.size());

    /* Defrag: relocate the table, then every leaf; entries follow through the
     * batch hook (the old leaf block is already freed when it runs). */
    zsetTableDefrag(zs, forceRelocate);
    cursor = 0;
    do {
        cursor = orderedIndexScanDefrag(zs->oi, cursor, NULL, NULL, forceRelocate);
    } while (cursor != 0);
    ASSERT_TRUE(zsetCheck(zs, ref)) << "after defrag";

    orderedIndexSetMovedCallback(zs->oi, NULL, NULL);
    orderedIndexSetMovedBatchCallback(zs->oi, NULL);
    zsetTableRelease(zs->tab);
    orderedIndexFree(zs->oi);
    zsetTableSetForcePtr8(old);
}

class ZsetTableTest : public ::testing::Test {
  protected:
    static void SetUpTestSuite() {
        shared.minstring = sdsnew("minstring");
        shared.maxstring = sdsnew("maxstring");
    }
    static void TearDownTestSuite() {
        sdsfree(shared.minstring);
        shared.minstring = NULL;
        sdsfree(shared.maxstring);
        shared.maxstring = NULL;
    }
};

TEST_F(ZsetTableTest, Win5ChurnValidAfterEveryOp) {
    runZsetWorkload(MODE_WIN5, 6000, 2024);
}

TEST_F(ZsetTableTest, ForcedPtr8ChurnValidAfterEveryOp) {
    runZsetWorkload(MODE_PTR8, 6000, 2025);
}

TEST_F(ZsetTableTest, ConvertToPtr8MidRun) {
    runZsetWorkload(MODE_CONVERT_AT_OP, 6000, 2026);
}

/* An address that does not fit WIN5 in the middle of an add, a single move
 * or a leaf rebuild batch: the table rebuilds as PTR8 inside the hook. */
TEST_F(ZsetTableTest, EncodeFailureRebuildsAsPtr8) {
    for (unsigned s = 0; s < 6; s++) runZsetWorkload(MODE_FAIL_NEW_ENCODE, 4000, 3000 + s);
}

/* A zset of n members, member i is "m<i*7919 % 100003>", score i % 977. */
static void fillZset(zset *zs, std::map<std::string, double> &ref, int from, int to) {
    for (int i = from; i < to; i++) {
        std::string m = "m" + std::to_string(i * 7919 % 100003);
        if (ref.count(m)) continue;
        double sc = (double)(i % 977);
        OrderedIndexItem *n = orderedIndexInsert(zs->oi, sc, m.data(), m.size());
        zsetTableAdd(zs, n);
        ref[m] = sc;
    }
}

static void releaseZset(zset *zs) {
    orderedIndexSetMovedCallback(zs->oi, NULL, NULL);
    orderedIndexSetMovedBatchCallback(zs->oi, NULL);
    zsetTableRelease(zs->tab);
    orderedIndexFree(zs->oi);
}

/* A WIN5 -> PTR8 rebuild drops the pause counts, so a background
 * iteration (or a bulk-delete loop) that holds a pause and then converts the
 * table hits assert(pause > 0) on the new table when it resumes. The new table
 * must carry the counts. Before the fix the resume below aborts. */
TEST_F(ZsetTableTest, ConvertCarriesPauseState) {
    int old = zsetTableSetForcePtr8(0);
    zset zsv;
    zset *zs = &zsv;
    zs->tab = zsetTableCreate();
    zs->oi = orderedIndexCreate();
    zsetAttachIndexHook(zs);
    std::map<std::string, double> ref;
    fillZset(zs, ref, 0, 2000);
    ASSERT_FALSE(zsetTableIsPtr8(zs->tab));
    /* A reader holds the table paused (rehash and shrink), then it is converted. */
    zsetTablePauseRehashing(zs->tab);
    zsetTablePauseAutoShrink(zs);
    zsetTableConvertToPtr8(zs);
    ASSERT_TRUE(zsetTableIsPtr8(zs->tab));
    /* The new table carries the counts, so these resumes do not assert. */
    zsetTableResumeAutoShrink(zs);
    zsetTableResumeRehashing(zs->tab);
    ASSERT_TRUE(zsetCheck(zs, ref));
    fillZset(zs, ref, 2000, 5000);
    ASSERT_TRUE(zsetCheck(zs, ref));
    releaseZset(zs);
    zsetTableSetForcePtr8(old);
}

/* A scan callback that adds a member can make the WIN5 table
 * rebuild as PTR8 while the scan is reading the old table. The rebuild must not
 * free the old table under the scan. This callback, on its first call, forces
 * the next new encode to fail so the add converts the table mid-scan. Before
 * the fix the old table was freed and the next scan step read freed memory. */
struct ConvScanCtx {
    zset *zs;
    std::map<std::string, double> *ref;
    int adds;
    long long converting_rewrites; /* table rewrites of the add that converted the table */
    std::set<std::string> seen;
};
/* Reads every emitted member (a stale entry reads a freed record under ASAN)
 * and, while the table is WIN5, adds a member per call with the test hook set
 * so that the SECOND new-handle encode fails: an add that moves no record
 * encodes once (the add itself) and passes; the first add whose insert
 * rebuilds a leaf fails inside the moved batch, so the table is rebuilt as
 * PTR8 from the hook with n > 0 records in flight, while this scan reads it. */
static void convScanCb(void *privdata, const OrderedIndexItem *item) {
    ConvScanCtx *c = (ConvScanCtx *)privdata;
    const char *p;
    size_t len;
    orderedIndexItemGetElement(item, &p, &len);
    c->seen.insert(std::string(p, len));
    if (zsetTableIsPtr8(c->zs->tab) || c->adds >= 2000) return;
    zsetTableFailNewEncodeAfter(2);
    long long before = zset_table_rewrites;
    std::string m = "conv-add-" + std::to_string(c->adds++);
    OrderedIndexItem *n = orderedIndexInsert(c->zs->oi, 1.0 + c->adds, m.data(), m.size());
    zsetTableAdd(c->zs, n);
    (*c->ref)[m] = 1.0 + c->adds;
    if (zsetTableIsPtr8(c->zs->tab)) c->converting_rewrites = zset_table_rewrites - before;
    zsetTableFailNewEncodeAfter(0);
}
/* Small sets (one or two leaves), so that the rebuild that converts the table
 * moves most records and the entries the scan still reads from the old table
 * in the same call point at a freed leaf block (heap-use-after-free under
 * ASAN before the fix: the scan kept reading the old table). */
TEST_F(ZsetTableTest, ScanAddTriggersConvertToPtr8) {
    for (int round = 0; round < 8; round++) {
        int old = zsetTableSetForcePtr8(0);
        zset zsv;
        zset *zs = &zsv;
        zs->tab = zsetTableCreate();
        zs->oi = orderedIndexCreate();
        zsetAttachIndexHook(zs);
        std::map<std::string, double> ref;
        fillZset(zs, ref, round * 1000, round * 1000 + 100 + round * 4);
        ASSERT_FALSE(zsetTableIsPtr8(zs->tab));
        ConvScanCtx c = {zs, &ref, 0, 0, {}};
        unsigned long cursor = 0;
        do {
            cursor = zsetTableScan(zs, cursor, convScanCb, &c);
        } while (cursor);
        zsetTableFailNewEncodeAfter(0);
        /* The table was rebuilt from inside a moved hook (the converting add
         * rewrote entries), the scan did not crash or read a freed record,
         * every member present for the whole scan was emitted at least once,
         * and every member, including those added mid-scan, is present. */
        ASSERT_TRUE(zsetTableIsPtr8(zs->tab)) << "round " << round;
        ASSERT_GT(c.converting_rewrites, 0) << "round " << round << " adds " << c.adds;
        for (auto &kv : ref) {
            if (kv.first.compare(0, 9, "conv-add-") == 0) continue;
            ASSERT_TRUE(c.seen.count(kv.first)) << kv.first;
        }
        ASSERT_TRUE(zsetCheck(zs, ref));
        fillZset(zs, ref, 50000, 53000);
        ASSERT_TRUE(zsetCheck(zs, ref));
        releaseZset(zs);
        zsetTableSetForcePtr8(old);
    }
}

/* Adds members one at a time until the table starts a rehash, then moves the
 * rehash forward by `depth` steps. Returns false when no rehash started. */
static bool growIntoRehash(zset *zs, std::map<std::string, double> &ref, int *next, int depth) {
    for (int guard = 0; guard < 200000; guard++) {
        fillZset(zs, ref, *next, *next + 1);
        (*next)++;
        if (!zsetTableIsRehashing(zs->tab)) continue;
        if (depth > 0) zsetTableRehashSteps(zs->tab, depth);
        if (zsetTableIsRehashing(zs->tab)) return true;
    }
    return false;
}

/* A WIN5 -> PTR8 rebuild while the table is in the middle of a
 * rehash. The rebuild walked the table with the cursor scan, which emits the
 * entries of the old table's wide buckets once per overlapping new bucket
 * (2-3 times), so the size assert of the rebuild fired and the server
 * crashed. Convert at several depths of several rehashes. */
TEST_F(ZsetTableTest, ConvertToPtr8WhileRehashing) {
    for (int round = 0; round < 8; round++) {
        int old = zsetTableSetForcePtr8(0);
        zset zsv;
        zset *zs = &zsv;
        zs->tab = zsetTableCreate();
        zs->oi = orderedIndexCreate();
        zsetAttachIndexHook(zs);
        ASSERT_FALSE(zsetTableIsPtr8(zs->tab));
        std::map<std::string, double> ref;
        int next = 0;
        fillZset(zs, ref, 0, 300 + round * 1700);
        ASSERT_TRUE(growIntoRehash(zs, ref, &next, round * 5)) << "round " << round;
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        zsetTableConvertToPtr8(zs);
        ASSERT_TRUE(zsetTableIsPtr8(zs->tab));
        ASSERT_FALSE(zsetTableIsRehashing(zs->tab));
        ASSERT_TRUE(zsetCheck(zs, ref)) << "round " << round;
        /* Keep going on the PTR8 table. */
        fillZset(zs, ref, next, next + 3000);
        ASSERT_TRUE(zsetCheck(zs, ref)) << "round " << round;
        releaseZset(zs);
        zsetTableSetForcePtr8(old);
    }
}

/* Counts how often every element comes out of a full cursor scan. */
static std::map<std::string, int> scanCounts(zset *zs, int steps_between_calls, int *calls) {
    std::map<std::string, int> seen;
    unsigned long cursor = 0;
    *calls = 0;
    do {
        std::vector<const OrderedIndexItem *> got;
        cursor = zsetTableScan(zs, cursor, collectItem, &got);
        for (auto *it : got) seen[itemEle(it)]++;
        (*calls)++;
        if (steps_between_calls) zsetTableRehashSteps(zs->tab, steps_between_calls);
    } while (cursor);
    return seen;
}

/* ZSCAN during a rehash. A full scan of a table that does not change
 * returns every member exactly once, with one or two tables live (base's
 * hashtable does the same). With rehash steps between the calls, members
 * present for the whole scan come out exactly once too: the cursor is a
 * position in the hash space and each call returns the members of one hash
 * range, whichever table they are in. */
TEST_F(ZsetTableTest, ScanDuringRehashExactlyOnce) {
    for (int ptr8 = 0; ptr8 < 2; ptr8++) {
        for (int round = 0; round < 6; round++) {
            int old = zsetTableSetForcePtr8(ptr8);
            zset zsv;
            zset *zs = &zsv;
            zs->tab = zsetTableCreate();
            zs->oi = orderedIndexCreate();
            zsetAttachIndexHook(zs);
            std::map<std::string, double> ref;
            int next = 0;
            fillZset(zs, ref, 0, 300 + round * 4000);
            ASSERT_TRUE(growIntoRehash(zs, ref, &next, round * 3)) << "round " << round;
            ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
            int calls;
            /* Table unchanged during the scan. */
            std::map<std::string, int> seen = scanCounts(zs, 0, &calls);
            ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
            ASSERT_EQ(seen.size(), ref.size()) << "round " << round;
            for (auto &kv : seen) ASSERT_EQ(kv.second, 1) << "round " << round << " member " << kv.first;
            /* Rehash moves on between the calls (and finishes during the scan
             * in the later rounds). */
            seen = scanCounts(zs, 1 + round * 7, &calls);
            ASSERT_EQ(seen.size(), ref.size()) << "round " << round;
            for (auto &kv : seen) ASSERT_EQ(kv.second, 1) << "round " << round << " member " << kv.first;
            ASSERT_TRUE(zsetCheck(zs, ref));
            releaseZset(zs);
            zsetTableSetForcePtr8(old);
        }
    }
}

/* Members added while the scan runs come out at most once; the members
 * present for the whole scan exactly once. The table grows through several
 * rehashes during the scan. */
TEST_F(ZsetTableTest, ScanWhileGrowingNoDuplicates) {
    int old = zsetTableSetForcePtr8(0);
    zset zsv;
    zset *zs = &zsv;
    zs->tab = zsetTableCreate();
    zs->oi = orderedIndexCreate();
    zsetAttachIndexHook(zs);
    std::map<std::string, double> ref;
    fillZset(zs, ref, 0, 5000);
    std::set<std::string> stable;
    for (auto &kv : ref) stable.insert(kv.first);
    std::map<std::string, int> seen;
    unsigned long cursor = 0;
    int next = 5000, calls = 0;
    do {
        std::vector<const OrderedIndexItem *> got;
        cursor = zsetTableScan(zs, cursor, collectItem, &got);
        for (auto *it : got) seen[itemEle(it)]++;
        fillZset(zs, ref, next, next + 40);
        next += 40;
        calls++;
        ASSERT_LT(calls, 1000000);
    } while (cursor);
    for (auto &m : stable) ASSERT_EQ(seen[m], 1) << "member " << m << " after " << calls << " calls";
    for (auto &kv : seen) ASSERT_LE(kv.second, 1) << "member " << kv.first;
    ASSERT_TRUE(zsetCheck(zs, ref));
    releaseZset(zs);
    zsetTableSetForcePtr8(old);
}

/* WIN5 entries keep only address bits: the decoded pointer equals the record. */
TEST_F(ZsetTableTest, Win5HandlesUseNoTagBits) {
    int old = zsetTableSetForcePtr8(0);
    zset zsv;
    zset *zs = &zsv;
    zs->tab = zsetTableCreate();
    zs->oi = orderedIndexCreate();
    zsetAttachIndexHook(zs);
    ASSERT_FALSE(zsetTableIsPtr8(zs->tab));
    for (int i = 0; i < 20000; i++) {
        std::string m = "m" + std::to_string(i * 7919 % 20011);
        OrderedIndexItem *n = orderedIndexInsert(zs->oi, (double)(i % 977), m.data(), m.size());
        zsetTableAdd(zs, n);
        ASSERT_EQ(((uintptr_t)n) >> 48, 0u);
    }
    ASSERT_GE(zsetTableWindowsUsed(), 1);
    ASSERT_LE(zsetTableWindowsUsed(), 64);
    std::map<std::string, double> ref;
    OrderedIndexIterator iter;
    orderedIndexInitIterator(&iter, zs->oi);
    OrderedIndexItem *it;
    while ((it = orderedIndexNext(&iter)) != NULL) ref[itemEle(it)] = orderedIndexItemGetScore(it);
    ASSERT_TRUE(zsetCheck(zs, ref));
    orderedIndexSetMovedCallback(zs->oi, NULL, NULL);
    orderedIndexSetMovedBatchCallback(zs->oi, NULL);
    zsetTableRelease(zs->tab);
    orderedIndexFree(zs->oi);
    zsetTableSetForcePtr8(old);
}

/* A zset freed by UNLINK (or FLUSHALL ASYNC) is released in the bio
 * lazy-free thread. A table released mid-rehash removed itself from the
 * process-wide rehash list there, while the main thread adds tables to the
 * list (startResize), removes them (finishRehash) and walks it (the cron,
 * zsetTableIncrementalRehash): the adlist asserted or the server crashed in
 * listAddNodeTail, and under ThreadSanitizer this test reported the race.
 * Now the list is main-thread only: freeObjAsync unlists the table
 * (zsetTableUnlistRehash) before the handoff, and the release off the main
 * thread finds no node and touches nothing (checked here per table; the hook
 * asserts the main thread). Clean under ThreadSanitizer. */
TEST_F(ZsetTableTest, ReleaseInAnotherThreadWhileCronWalksRehashList) {
    monotonicInit(); /* the cron walk reads the clock */
    server.main_thread_id = pthread_self();
    zsetTableInitAsyncFree(); /* installs the rehash list hook, as the server does */
    int old = zsetTableSetForcePtr8(0);
    std::mutex mu;
    std::vector<zset *> handoff;
    std::atomic<bool> done(false);
    std::atomic<int> released(0);
    std::atomic<int> still_listed(0);
    /* The "bio lazy-free thread": releases the tables it is handed, like freeZsetObject. */
    std::thread freer([&] {
        for (;;) {
            std::vector<zset *> mine;
            {
                std::lock_guard<std::mutex> g(mu);
                mine.swap(handoff);
            }
            if (mine.empty()) {
                if (done.load()) break;
                std::this_thread::yield();
                continue;
            }
            for (zset *zs : mine) {
                /* The release off the main thread must find the table unlisted. */
                if (zsettab5RehashNode((zsettab5 *)zs->tab) != NULL) still_listed++;
                releaseZset(zs);
                delete zs;
                released++;
            }
        }
    });
    int handed = 0;
    for (int round = 0; round < 400; round++) {
        /* 8 tables left mid-rehash (all in the rehash list), handed over for release. */
        std::vector<zset *> batch;
        for (int j = 0; j < 8; j++) {
            zset *zs = new zset;
            zs->tab = zsetTableCreate();
            zs->oi = orderedIndexCreate();
            zsetAttachIndexHook(zs);
            std::map<std::string, double> ref;
            int next = 0;
            fillZset(zs, ref, 0, 100 + 300 * j);
            ASSERT_TRUE(growIntoRehash(zs, ref, &next, 0));
            ASSERT_NE(zsettab5RehashNode((zsettab5 *)zs->tab), nullptr);
            batch.push_back(zs);
        }
        /* As freeObjAsync does before bioCreateLazyFreeJob: the table leaves the list on the main thread. */
        for (zset *zs : batch) {
            zsetTableUnlistRehash(zs);
            ASSERT_EQ(zsettab5RehashNode((zsettab5 *)zs->tab), nullptr);
            ASSERT_TRUE(zsetTableIsRehashing(zs->tab)); /* still mid-rehash, just not listed */
        }
        {
            std::lock_guard<std::mutex> g(mu);
            handoff.insert(handoff.end(), batch.begin(), batch.end());
        }
        handed += (int)batch.size();
        /* Meanwhile the main thread resizes small tables (list add + remove) and runs the cron walk. */
        for (int k = 0; k < 20; k++) {
            zset zsv;
            zset *zs = &zsv;
            zs->tab = zsetTableCreate();
            zs->oi = orderedIndexCreate();
            zsetAttachIndexHook(zs);
            std::map<std::string, double> ref;
            fillZset(zs, ref, 0, 20 + k);
            zsetTableIncrementalRehash(50);
            releaseZset(zs);
        }
    }
    done = true;
    freer.join();
    ASSERT_EQ(released.load(), handed);
    ASSERT_EQ(still_listed.load(), 0);
    zsetTableSetForcePtr8(old);
}

/* The whole-keyspace handoff (emptyDbAsync): every listed table is
 * unlisted on the main thread; a table that stays alive (another db) joins the
 * list again at its next operation and the cron walk finishes it. */
TEST_F(ZsetTableTest, UnlistAllThenRejoinOnNextOperation) {
    monotonicInit();
    server.main_thread_id = pthread_self();
    zsetTableInitAsyncFree();
    for (int ptr8 = 0; ptr8 < 2; ptr8++) {
        int old = zsetTableSetForcePtr8(ptr8);
        zset zsv;
        zset *zs = &zsv;
        zs->tab = zsetTableCreate();
        zs->oi = orderedIndexCreate();
        zsetAttachIndexHook(zs);
        std::map<std::string, double> ref;
        int next = 0;
        fillZset(zs, ref, 0, 2000);
        ASSERT_TRUE(growIntoRehash(zs, ref, &next, 0));
        zsetTableUnlistAllRehash();
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        ASSERT_EQ(zsetTableIncrementalRehash(1u << 30), 0u); /* nothing listed: the walk is a no-op */
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        /* The next operation steps the rehash and lists the table again. */
        std::string m = "rejoin";
        ASSERT_EQ(zsetTableFind(zs, m.data(), m.size()), nullptr);
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        zsetTableIncrementalRehash(1u << 30);
        ASSERT_FALSE(zsetTableIsRehashing(zs->tab)) << "ptr8 " << ptr8;
        ASSERT_TRUE(zsetCheck(zs, ref));
        releaseZset(zs);
        zsetTableSetForcePtr8(old);
    }
}

/* Active defrag reallocates the table struct (zsetTableDefrag) while
 * the table is in the process-wide rehash list by pointer. Before the fix the
 * list kept the old pointer: the cron walk stepped the freed struct (use after
 * free, heap corruption in the server) and the moved table never left the
 * list, so its rehash was never finished by the cron. Here the walk must
 * finish the rehash of the moved table. */
static void *moveBlock(void *p) {
    size_t sz = zmalloc_usable_size(p);
    void *n = zmalloc(sz);
    memcpy(n, p, sz);
    zfree(p);
    return n;
}

TEST_F(ZsetTableTest, DefragMovesTableKeepsRehashListPointer) {
    monotonicInit();
    server.main_thread_id = pthread_self();
    zsetTableInitAsyncFree(); /* installs the rehash list hook, as the server does */
    for (int ptr8 = 0; ptr8 < 2; ptr8++) {
        int old = zsetTableSetForcePtr8(ptr8);
        zset zsv;
        zset *zs = &zsv;
        zs->tab = zsetTableCreate();
        zs->oi = orderedIndexCreate();
        zsetAttachIndexHook(zs);
        std::map<std::string, double> ref;
        int next = 0;
        fillZset(zs, ref, 0, 2000);
        ASSERT_TRUE(growIntoRehash(zs, ref, &next, 0));
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        /* As defragZset does: the struct and its blocks move, the hooks are re-attached. */
        zsetTableDefrag(zs, moveBlock);
        zsetAttachIndexHook(zs);
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab));
        /* The cron walk finds the moved table in the list and finishes its rehash. */
        zsetTableIncrementalRehash(1u << 30);
        ASSERT_FALSE(zsetTableIsRehashing(zs->tab)) << "ptr8 " << ptr8;
        ASSERT_TRUE(zsetCheck(zs, ref));
        fillZset(zs, ref, next, next + 1000);
        ASSERT_TRUE(zsetCheck(zs, ref));
        releaseZset(zs);
        zsetTableSetForcePtr8(old);
    }
}

/* Every table that finishes a rehash leaves the process-wide rehash
 * list. That removal was a linear listSearchKey, so with N tables rehashing at
 * once (sorted sets that grow in lock step) finishing them cost O(N^2): 100k
 * sets growing round-robin took 13 s for the round that finished their
 * rehashes, 0.6 s on base. The table now keeps its node and leaves in O(1).
 * 60k tables, finished in the reverse order of their registration (the worst
 * case for the linear search): seconds before the fix, milliseconds after.
 * The time bound is relative to the time this same test needs to build the
 * tables (O(N) with a large constant: 17 inserts and a growth per table), so
 * a slow CI host moves both sides: development host, build 0.35 s, finish
 * 0.04 s with the O(1) leave and 4.3 s with the linear search. */
TEST_F(ZsetTableTest, ManyTablesFinishRehashInReverseOrderIsLinear) {
    monotonicInit();
    server.main_thread_id = pthread_self();
    zsetTableInitAsyncFree(); /* installs the rehash list hook, as the server does */
    int old = zsetTableSetForcePtr8(0);
    const int N = 60000;
    std::vector<zset *> sets;
    auto t_build = std::chrono::steady_clock::now();
    for (int i = 0; i < N; i++) {
        zset *zs = new zset;
        zs->tab = zsetTableCreate();
        zs->oi = orderedIndexCreate();
        zsetAttachIndexHook(zs);
        /* Past the first growth (17 entries at 85% of 2 home buckets): the table is now rehashing. */
        for (int j = 0; j < 40 && !zsetTableIsRehashing(zs->tab); j++) {
            std::string m = "m" + std::to_string(j);
            zsetTableAdd(zs, orderedIndexInsert(zs->oi, (double)j, m.data(), m.size()));
        }
        ASSERT_TRUE(zsetTableIsRehashing(zs->tab)) << i;
        sets.push_back(zs);
    }
    auto t0 = std::chrono::steady_clock::now();
    double build_secs = std::chrono::duration<double>(t0 - t_build).count();
    for (int i = N - 1; i >= 0; i--) zsetTableRehashSteps(sets[i]->tab, 1 << 20);
    double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    for (zset *zs : sets) ASSERT_FALSE(zsetTableIsRehashing(zs->tab));
    printf("build %.2f s, finish %.2f s for %d tables\n", build_secs, secs, N);
    EXPECT_LT(secs, build_secs + 2.0) << "finishing " << N << " rehashes took " << secs << " s (building them took "
                                      << build_secs << " s): the leave of the rehash list is not O(1) any more?";
    /* The list is empty again: the cron walk has nothing to do. */
    EXPECT_EQ(zsetTableIncrementalRehash(1000), 0u);
    for (zset *zs : sets) {
        releaseZset(zs);
        delete zs;
    }
    zsetTableSetForcePtr8(old);
}

} // namespace
