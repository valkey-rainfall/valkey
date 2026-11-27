/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <set>
#include <unordered_map>
#include <vector>
#include <string>

#include "generated_wrappers.hpp"

extern "C" {
#include "fmacros.h"
#include "hashtable.h"
#include "zsettab.h"
#include "zmalloc.h"
#include "mt19937-64.h"
#include "monotonic.h"
extern bool accurate;
}

namespace {

/* xorshift-style generator; <random> clashes with server macros. */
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
template <typename T>
void shuffleVec(std::vector<T> &v, Rng &rng) {
    for (size_t i = v.size(); i > 1; i--) std::swap(v[i - 1], v[rng() % i]);
}

/* Records: the key of record h is keys[h]. A handle is an index. */
struct Store {
    std::vector<uint64_t> keys;
    uint64_t salt = 0x9E3779B97F4A7C15ull;
    uint64_t hashKey(uint64_t k) const {
        uint64_t x = k + salt;
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ull;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebull;
        x ^= x >> 31;
        return x;
    }
};

static uint64_t storeHash(void *ctx, uint64_t h) {
    Store *s = (Store *)ctx;
    return s->hashKey(s->keys[h]);
}
static bool storeEquals(void *ctx, uint64_t h, const void *key) {
    Store *s = (Store *)ctx;
    return s->keys[h] == *(const uint64_t *)key;
}
static void storePrefetch(void *ctx, uint64_t h) {
    Store *s = (Store *)ctx;
    __builtin_prefetch(&s->keys[h]);
}

static const zsettab8Type kType = {storeHash, storeEquals, storePrefetch};

static void scanCollect(void *priv, uint64_t h) {
    ((std::vector<uint64_t> *)priv)->push_back(h);
}

class ZsetTabTest : public ::testing::Test {
  protected:
    Store store;
    zsettab8 *t = nullptr;
    void SetUp() override {
        init_genrand64(12345);
        t = zsettab8Create(&kType, &store);
    }
    void TearDown() override {
        zsettab8Release(t);
    }
    uint64_t addKey(uint64_t key) {
        uint64_t h = (uint64_t)store.keys.size();
        store.keys.push_back(key);
        zsettab8Add(t, store.hashKey(key), h);
        return h;
    }
    bool find(uint64_t key, uint64_t *h = nullptr) {
        return zsettab8Find(t, store.hashKey(key), &key, h);
    }
};

} // namespace

TEST_F(ZsetTabTest, basic) {
    EXPECT_EQ(0u, zsettab8Size(t));
    uint64_t h;
    EXPECT_FALSE(find(1, &h));
    uint64_t h1 = addKey(1);
    uint64_t h2 = addKey(2);
    EXPECT_EQ(2u, zsettab8Size(t));
    ASSERT_TRUE(find(1, &h));
    EXPECT_EQ(h1, h);
    ASSERT_TRUE(find(2, &h));
    EXPECT_EQ(h2, h);
    EXPECT_FALSE(find(3));
    uint64_t k = 1;
    EXPECT_TRUE(zsettab8Delete(t, store.hashKey(1), &k, &h));
    EXPECT_EQ(h1, h);
    EXPECT_FALSE(find(1));
    EXPECT_FALSE(zsettab8Delete(t, store.hashKey(1), &k, &h));
    EXPECT_TRUE(zsettab8Validate(t));
}

TEST_F(ZsetTabTest, replace_and_delete_handle) {
    for (uint64_t i = 0; i < 1000; i++) addKey(i);
    /* Move record of key 500 to a new handle. */
    uint64_t old_h;
    ASSERT_TRUE(find(500, &old_h));
    uint64_t new_h = (uint64_t)store.keys.size();
    store.keys.push_back(500);
    EXPECT_TRUE(zsettab8Replace(t, store.hashKey(500), old_h, new_h));
    uint64_t h;
    ASSERT_TRUE(find(500, &h));
    EXPECT_EQ(new_h, h);
    EXPECT_FALSE(zsettab8Replace(t, store.hashKey(500), old_h, new_h + 1));
    EXPECT_FALSE(zsettab8DeleteHandle(t, store.hashKey(500), old_h));
    EXPECT_TRUE(zsettab8DeleteHandle(t, store.hashKey(500), new_h));
    EXPECT_FALSE(find(500));
    EXPECT_EQ(999u, zsettab8Size(t));
    EXPECT_TRUE(zsettab8Validate(t));
}

/* The size classes: powers of two up to 4096 buckets, then four steps per doubling. */
TEST_F(ZsetTabTest, size_classes) {
    std::vector<size_t> seen;
    size_t last = 0;
    for (uint64_t i = 0; i < 400000; i++) {
        addKey(i);
        zsettab8RehashSteps(t, 1 << 30);
        size_t b = zsettab8Buckets(t);
        if (b != last) {
            seen.push_back(b);
            last = b;
        }
    }
    /* Allocated buckets (two of them are spare, the rest are homes). */
    std::vector<size_t> expect = {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 5120, 6144, 7168, 8192,
                                  10240, 12288, 14336, 16384, 20480, 24576, 28672, 32768, 40960};
    ASSERT_GE(seen.size(), expect.size());
    for (size_t i = 0; i < expect.size(); i++) EXPECT_EQ(expect[i], seen[i]) << i;
    /* Fill at the end stays between 64% and 80%. */
    double fill = (double)zsettab8Size(t) / (zsettab8Buckets(t) * 6.0);
    EXPECT_LE(fill, 0.85);
    EXPECT_GE(fill, 0.5);
}

TEST_F(ZsetTabTest, grow_and_shrink_validate) {
    const int N = 200000;
    for (int i = 0; i < N; i++) {
        addKey((uint64_t)i * 7919 + 13);
        if (i % 20011 == 0) { ASSERT_TRUE(zsettab8Validate(t)); }
    }
    zsettab8RehashSteps(t, 1 << 30);
    ASSERT_TRUE(zsettab8Validate(t));
    for (int i = 0; i < N; i++) {
        ASSERT_TRUE(find((uint64_t)i * 7919 + 13)) << i;
    }
    for (int i = 0; i < N - 50; i++) {
        uint64_t k = (uint64_t)i * 7919 + 13;
        ASSERT_TRUE(zsettab8Delete(t, store.hashKey(k), &k, nullptr));
        if (i % 20011 == 0) { ASSERT_TRUE(zsettab8Validate(t)); }
    }
    /* A shrink starts only on a delete and only when no rehash runs, so the
     * table can lag one class behind the last deletes: finish the rehash and
     * delete + re-add one key to run the check, up to a few times. */
    for (int r = 0; r < 4; r++) {
        zsettab8RehashSteps(t, 1 << 30);
        uint64_t k = (uint64_t)(N - 1) * 7919 + 13, h;
        ASSERT_TRUE(zsettab8Delete(t, store.hashKey(k), &k, &h));
        zsettab8Add(t, store.hashKey(k), h);
    }
    zsettab8RehashSteps(t, 1 << 30);
    EXPECT_EQ(50u, zsettab8Size(t));
    EXPECT_LE(zsettab8Buckets(t), 16u);
    ASSERT_TRUE(zsettab8Validate(t));
    for (int i = N - 50; i < N; i++) ASSERT_TRUE(find((uint64_t)i * 7919 + 13));
}

/* Random operations against std::unordered_map, with validation and full scans. */
static void differential(ZsetTabTest *self, Store &store, zsettab8 *t, size_t ops, uint64_t key_space, unsigned seed) {
    (void)self;
    Rng rng(seed);
    std::unordered_map<uint64_t, uint64_t> model;
    std::vector<uint64_t> free_handles;
    auto newHandle = [&](uint64_t key) {
        uint64_t h;
        if (!free_handles.empty()) {
            h = free_handles.back();
            free_handles.pop_back();
            store.keys[h] = key;
        } else {
            h = (uint64_t)store.keys.size();
            store.keys.push_back(key);
        }
        return h;
    };
    /* Grow and shrink phases so that the table resizes up and down repeatedly. */
    for (size_t op = 0; op < ops; op++) {
        size_t phase = (op / (ops / 8 + 1)) % 4;
        unsigned add_pct = phase == 0 ? 70 : phase == 1 ? 40 : phase == 2 ? 60 : 25;
        uint64_t key = rng() % key_space;
        uint64_t hash = store.hashKey(key);
        unsigned r = rng() % 100;
        auto it = model.find(key);
        uint64_t h;
        if (r < add_pct) {
            if (it == model.end()) {
                uint64_t nh = newHandle(key);
                zsettab8Add(t, hash, nh);
                model[key] = nh;
            } else {
                ASSERT_TRUE(zsettab8Find(t, hash, &key, &h));
                ASSERT_EQ(it->second, h);
            }
        } else if (r < add_pct + 10) {
            /* move the record to another handle */
            if (it != model.end()) {
                uint64_t nh = newHandle(key);
                ASSERT_TRUE(zsettab8Replace(t, hash, it->second, nh));
                free_handles.push_back(it->second);
                it->second = nh;
            }
        } else if (r < add_pct + 25) {
            bool ok = zsettab8Find(t, hash, &key, &h);
            ASSERT_EQ(it != model.end(), ok);
            if (ok) { ASSERT_EQ(it->second, h); }
        } else {
            if (it != model.end()) {
                if (rng() % 2) {
                    ASSERT_TRUE(zsettab8Delete(t, hash, &key, &h));
                    ASSERT_EQ(it->second, h);
                } else {
                    ASSERT_TRUE(zsettab8DeleteHandle(t, hash, it->second));
                }
                free_handles.push_back(it->second);
                model.erase(it);
            } else {
                ASSERT_FALSE(zsettab8Delete(t, hash, &key, &h));
            }
        }
        ASSERT_EQ(model.size(), zsettab8Size(t));
        if (op % (ops / 40 + 1) == 0) {
            ASSERT_TRUE(zsettab8Validate(t)) << "op " << op;
            /* The table does not change during this scan (a rehash may be in
             * progress), so a full scan gives every entry exactly once. */
            std::vector<uint64_t> got;
            uint64_t cur = 0;
            do {
                cur = zsettab8Scan(t, cur, scanCollect, &got);
            } while (cur != 0);
            std::set<uint64_t> uniq(got.begin(), got.end());
            std::set<uint64_t> want;
            for (auto &kv : model) want.insert(kv.second);
            ASSERT_EQ(want, uniq) << "op " << op;
            ASSERT_EQ(want.size(), got.size()) << "op " << op << ": an entry came out twice";
        }
    }
}

TEST_F(ZsetTabTest, differential_small) {
    differential(this, store, t, 300000, 5000, 1);
}

TEST_F(ZsetTabTest, differential_large) {
    size_t ops = accurate ? 20000000 : 3000000;
    differential(this, store, t, ops, accurate ? 3000000 : 600000, 2);
}

TEST_F(ZsetTabTest, differential_dense_keyspace) {
    differential(this, store, t, 2000000, 300, 3);
}

/* A static table is scanned exactly once. */
TEST_F(ZsetTabTest, scan_static_exactly_once) {
    for (uint64_t i = 0; i < 100000; i++) addKey(i * 3);
    zsettab8RehashSteps(t, 1 << 30);
    std::vector<uint64_t> got;
    uint64_t cur = 0;
    do {
        cur = zsettab8Scan(t, cur, scanCollect, &got);
    } while (cur != 0);
    EXPECT_EQ(100000u, got.size());
    std::set<uint64_t> uniq(got.begin(), got.end());
    EXPECT_EQ(100000u, uniq.size());
}

/* Elements present for the whole scan are returned while the table grows and shrinks. */
static void scanUnderResize(ZsetTabTest *self, Store &store, zsettab8 *t, int initial, bool grow_first, unsigned seed) {
    (void)self;
    Rng rng(seed);
    std::set<uint64_t> stable;
    uint64_t next_key = 0;
    for (int i = 0; i < initial; i++) {
        uint64_t h = (uint64_t)store.keys.size();
        store.keys.push_back(next_key);
        zsettab8Add(t, store.hashKey(next_key), h);
        stable.insert(h);
        next_key++;
    }
    std::vector<uint64_t> volatile_handles;
    std::set<uint64_t> got;
    uint64_t cur = 0;
    int calls = 0;
    bool growing = grow_first;
    do {
        cur = zsettab8Scan(t, cur, [](void *p, uint64_t h) { ((std::set<uint64_t> *)p)->insert(h); }, &got);
        calls++;
        /* Between scan calls change the table a lot. */
        int burst = 1 + rng() % 400;
        if (calls % 50 == 0) growing = !growing;
        for (int j = 0; j < burst; j++) {
            if (growing || volatile_handles.empty()) {
                uint64_t h = (uint64_t)store.keys.size();
                store.keys.push_back(next_key);
                zsettab8Add(t, store.hashKey(next_key), h);
                volatile_handles.push_back(h);
                next_key++;
            } else {
                size_t idx = rng() % volatile_handles.size();
                uint64_t h = volatile_handles[idx];
                volatile_handles[idx] = volatile_handles.back();
                volatile_handles.pop_back();
                uint64_t key = store.keys[h];
                ASSERT_TRUE(zsettab8Delete(t, store.hashKey(key), &key, nullptr));
            }
        }
        ASSERT_LT(calls, 100000000);
    } while (cur != 0);
    for (uint64_t h : stable) ASSERT_TRUE(got.count(h)) << "missing handle " << h << " after " << calls << " calls";
}

TEST_F(ZsetTabTest, scan_under_resize_small) {
    scanUnderResize(this, store, t, 300, true, 5);
}

TEST_F(ZsetTabTest, scan_under_resize_np2) {
    scanUnderResize(this, store, t, 60000, true, 6);
}

TEST_F(ZsetTabTest, scan_under_resize_shrinking) {
    scanUnderResize(this, store, t, 120000, false, 7);
}

TEST_F(ZsetTabTest, scan_during_rehash) {
    for (uint64_t i = 0; i < 50000; i++) addKey(i);
    zsettab8RehashSteps(t, 1 << 30);
    /* Force a rehash and scan while it is half done. */
    ASSERT_TRUE(zsettab8Expand(t, 90000));
    ASSERT_TRUE(zsettab8IsRehashing(t));
    zsettab8RehashSteps(t, 2000);
    ASSERT_TRUE(zsettab8IsRehashing(t));
    std::vector<uint64_t> got;
    uint64_t cur = 0;
    do {
        cur = zsettab8Scan(t, cur, scanCollect, &got);
    } while (cur != 0);
    std::set<uint64_t> uniq(got.begin(), got.end());
    EXPECT_EQ(50000u, uniq.size());
    EXPECT_TRUE(zsettab8Validate(t));
}

TEST_F(ZsetTabTest, lookups_during_rehash) {
    for (uint64_t i = 0; i < 40000; i++) addKey(i);
    zsettab8RehashSteps(t, 1 << 30);
    ASSERT_TRUE(zsettab8Expand(t, 100000));
    for (int round = 0; round < 3; round++) {
        /* keep the rehash running while checking: use validate and finds, which each take steps */
        for (uint64_t i = 0; i < 40000; i += 37) {
            uint64_t h;
            ASSERT_TRUE(find(i, &h));
            ASSERT_EQ(i, store.keys[h]);
        }
        ASSERT_TRUE(zsettab8Validate(t));
    }
    for (uint64_t i = 40000; i < 41000; i++) addKey(i);
    zsettab8RehashSteps(t, 1 << 30);
    EXPECT_FALSE(zsettab8IsRehashing(t));
    for (uint64_t i = 0; i < 41000; i++) ASSERT_TRUE(find(i));
}

TEST_F(ZsetTabTest, find_batch) {
    for (uint64_t i = 0; i < 100000; i++) addKey(i * 2); /* even keys present */
    Rng rng(9);
    for (int round = 0; round < 2000; round++) {
        if (round == 1000) {
            zsettab8Expand(t, 300000); /* run the rest during a rehash */
        }
        int n = 1 + rng() % ZSETTAB_BATCH_MAX;
        uint64_t keys[ZSETTAB_BATCH_MAX];
        uint64_t hashes[ZSETTAB_BATCH_MAX];
        const void *kp[ZSETTAB_BATCH_MAX];
        uint64_t handles[ZSETTAB_BATCH_MAX];
        for (int i = 0; i < n; i++) {
            keys[i] = rng() % 200000;
            hashes[i] = store.hashKey(keys[i]);
            kp[i] = &keys[i];
        }
        uint64_t found = zsettab8FindBatch(t, n, hashes, kp, handles);
        for (int i = 0; i < n; i++) {
            bool want = keys[i] % 2 == 0 && keys[i] < 200000;
            ASSERT_EQ(want, (bool)((found >> i) & 1)) << keys[i];
            if (want) { ASSERT_EQ(keys[i], store.keys[handles[i]]); }
        }
    }
}

/* The incremental lookup of the key prefetcher: every step prefetches one line
 * and returns true while another is useful; it ends within a bounded number of
 * steps (home + 2 overflow buckets per table, one step per candidate record)
 * for present and absent keys, with and without a rehash running, and leaves
 * the table unchanged (the real lookups after it still find every key). */
TEST_F(ZsetTabTest, incremental_find_terminates) {
    for (uint64_t i = 0; i < 50000; i++) addKey(i * 2);
    Rng rng(11);
    for (int round = 0; round < 4000; round++) {
        if (round == 2000) zsettab8Expand(t, 200000); /* the rest during a rehash */
        uint64_t key = rng() % 120000;
        zsettabFindState st;
        zsettab8FindInit(&st, t, store.hashKey(key), &key);
        int steps = 0;
        while (zsettab8FindStep(&st)) {
            steps++;
            ASSERT_LE(steps, 2 * (3 + 3 * 6)) << key; /* buckets plus candidates, both tables */
        }
        ASSERT_FALSE(zsettab8FindStep(&st));
    }
    for (uint64_t i = 0; i < 50000; i++) ASSERT_TRUE(find(i * 2));
    ASSERT_TRUE(zsettab8Validate(t));
}

TEST_F(ZsetTabTest, delete_batch) {
    const int N = 60000;
    for (int i = 0; i < N; i++) addKey(i);
    std::vector<uint64_t> order(N);
    for (int i = 0; i < N; i++) order[i] = i;
    Rng rng(11);
    shuffleVec(order, rng);
    size_t pos = 0;
    int batch_no = 0;
    while (pos < order.size() - 100) {
        int n = 1 + rng() % ZSETTAB_BATCH_MAX;
        uint64_t hashes[ZSETTAB_BATCH_MAX];
        uint64_t handles[ZSETTAB_BATCH_MAX];
        for (int i = 0; i < n; i++) {
            handles[i] = order[pos + i];
            hashes[i] = store.hashKey(store.keys[handles[i]]);
        }
        ASSERT_EQ(n, zsettab8DeleteHandleBatch(t, n, hashes, handles));
        /* second time they are gone */
        ASSERT_EQ(0, zsettab8DeleteHandleBatch(t, n, hashes, handles));
        pos += n;
        if (++batch_no % 500 == 0) { ASSERT_TRUE(zsettab8Validate(t)); }
    }
    EXPECT_EQ(order.size() - pos, zsettab8Size(t));
    for (size_t i = pos; i < order.size(); i++) ASSERT_TRUE(find(store.keys[order[i]]));
    for (size_t i = 0; i < pos; i++) ASSERT_FALSE(find(store.keys[order[i]]));
    EXPECT_TRUE(zsettab8Validate(t));
}

/* Many keys with the same bucket: the stash takes the overflow, nothing is lost. */
TEST_F(ZsetTabTest, equal_low_hash_bits) {
    struct Collide {
        static uint64_t hash(void *ctx, uint64_t h) {
            return (((Store *)ctx)->keys[h] << 32) | 0x1234; /* identical low 32 bits */
        }
    };
    zsettab8Type type = {Collide::hash, storeEquals, nullptr};
    zsettab8 *c = zsettab8Create(&type, &store);
    std::vector<uint64_t> keys;
    for (uint64_t i = 0; i < 500; i++) {
        uint64_t h = (uint64_t)store.keys.size();
        store.keys.push_back(i);
        zsettab8Add(c, Collide::hash(&store, h), h);
    }
    EXPECT_GT(zsettab8StashSize(c), 0u);
    EXPECT_LE(zsettab8Buckets(c), 256u);
    EXPECT_TRUE(zsettab8Validate(c));
    for (uint64_t i = 0; i < 500; i++) {
        uint64_t h;
        uint64_t k = i;
        ASSERT_TRUE(zsettab8Find(c, (i << 32) | 0x1234, &k, &h));
        ASSERT_EQ(i, store.keys[h]);
    }
    std::vector<uint64_t> got;
    uint64_t cur = 0;
    do {
        cur = zsettab8Scan(c, cur, scanCollect, &got);
    } while (cur != 0);
    EXPECT_EQ(500u, got.size());
    uint64_t any;
    EXPECT_TRUE(zsettab8FairRandom(c, &any));
    for (uint64_t i = 0; i < 500; i++) {
        uint64_t k = i;
        ASSERT_TRUE(zsettab8Delete(c, (i << 32) | 0x1234, &k, nullptr));
    }
    EXPECT_EQ(0u, zsettab8Size(c));
    EXPECT_EQ(0u, zsettab8StashSize(c));
    zsettab8Release(c);
}

/* A scan callback that deletes entries (module ScanKey) must not hide a stash entry: a delete moves
 * the last stash entry into the hole, and the walk must still reach it. Every entry present when the
 * scan started is emitted (and deleted) once. Mode 0 deletes the entry the callback was called with;
 * mode 1 also deletes one other live "victim" entry per call, which moves a stash entry into a hole
 * anywhere in the stash. Victims may come out zero times, every other entry exactly once. */
static void scanDeletingCallbackCoversStash(Store &store, int mode) {
    struct Collide {
        static uint64_t hash(void *ctx, uint64_t h) {
            return (((Store *)ctx)->keys[h] << 32) | 0x1234; /* one home bucket in every table size */
        }
    };
    struct Ctx {
        zsettab8 *t;
        Store *store;
        int mode;
        std::vector<uint64_t> got;
        std::vector<uint64_t> victims; /* handles still to delete as "other" entries */
        bool stale = false;             /* a callback for an entry that was already deleted */
    };
    zsettab8Type type = {Collide::hash, storeEquals, nullptr};
    zsettab8 *c = zsettab8Create(&type, &store);
    Ctx ctx = {c, &store, mode, {}, {}, false};
    const uint64_t N = 500;
    size_t base = store.keys.size();
    for (uint64_t i = 0; i < N; i++) {
        uint64_t h = (uint64_t)store.keys.size();
        store.keys.push_back(i);
        zsettab8Add(c, Collide::hash(&store, h), h);
        if (mode == 1 && i % 3 == 1) ctx.victims.push_back(h);
    }
    ASSERT_GT(zsettab8StashSize(c), 0u);
    /* The rehash is paused for each call, as zsetTableScan does for a module callback; a shrink may
     * start under the scan (it allocates the new table only). */
    zsettab8PauseRehashing(c);
    uint64_t cur = 0;
    do {
        cur = zsettab8Scan(
            c, cur,
            [](void *p, uint64_t h) {
                Ctx *x = (Ctx *)p;
                x->got.push_back(h);
                if (!zsettab8DeleteHandle(x->t, Collide::hash(x->store, h), h)) x->stale = true;
                while (x->mode == 1 && !x->victims.empty()) {
                    uint64_t v = x->victims.back();
                    x->victims.pop_back();
                    if (v == h) continue;
                    if (zsettab8DeleteHandle(x->t, Collide::hash(x->store, v), v)) break;
                }
            },
            &ctx);
    } while (cur != 0);
    zsettab8ResumeRehashing(c);
    EXPECT_FALSE(ctx.stale);
    std::set<uint64_t> uniq(ctx.got.begin(), ctx.got.end());
    EXPECT_EQ(ctx.got.size(), uniq.size());
    for (uint64_t i = 0; i < N; i++) {
        uint64_t h = base + i;
        if (mode == 1 && i % 3 == 1) continue;
        EXPECT_TRUE(uniq.count(h)) << "entry " << i << " was never emitted";
    }
    EXPECT_EQ(0u, zsettab8Size(c)) << "entries never emitted survive the deleting scan";
    EXPECT_TRUE(zsettab8Validate(c));
    zsettab8Release(c);
}

TEST_F(ZsetTabTest, scan_deleting_callback_covers_stash) {
    scanDeletingCallbackCoversStash(store, 0);
}

TEST_F(ZsetTabTest, scan_deleting_callback_covers_stash_other_deletes) {
    scanDeletingCallbackCoversStash(store, 1);
}

TEST_F(ZsetTabTest, fair_random) {
    const int N = 5000;
    for (int i = 0; i < N; i++) addKey(i);
    zsettab8RehashSteps(t, 1 << 30);
    std::vector<int> count(N, 0);
    const int draws = 400000;
    for (int i = 0; i < draws; i++) {
        uint64_t h;
        ASSERT_TRUE(zsettab8FairRandom(t, &h));
        ASSERT_LT(h, (uint64_t)N);
        count[h]++;
    }
    /* Every entry is drawn; the spread is the one of a sampling by bucket runs, so only loose bounds. */
    int zero = 0, max = 0;
    for (int c : count) {
        if (c == 0) zero++;
        if (c > max) max = c;
    }
    EXPECT_EQ(0, zero);
    double mean = (double)draws / N;
    EXPECT_LT(max, mean * 3.5);
    /* Empty table. */
    zsettab8Empty(t);
    uint64_t h;
    EXPECT_FALSE(zsettab8FairRandom(t, &h));
}

static size_t defrag_calls;
static void *defragMove(void *p) {
    defrag_calls++;
    size_t sz = zmalloc_usable_size(p);
    void *n = zmalloc(sz);
    memcpy(n, p, sz);
    zfree(p);
    return n;
}

TEST_F(ZsetTabTest, defrag) {
    for (uint64_t i = 0; i < 30000; i++) addKey(i);
    ASSERT_TRUE(zsettab8Expand(t, 60000));
    zsettab8RehashSteps(t, 100);
    ASSERT_TRUE(zsettab8IsRehashing(t));
    defrag_calls = 0;
    int moved = zsettab8Defrag(t, defragMove);
    EXPECT_GE(moved, 2);
    zsettab8RehashSteps(t, 1 << 30);
    moved = zsettab8Defrag(t, defragMove);
    EXPECT_GE(moved, 1);
    for (uint64_t i = 0; i < 30000; i++) ASSERT_TRUE(find(i));
    EXPECT_TRUE(zsettab8Validate(t));
}

TEST_F(ZsetTabTest, memory_accounting) {
    size_t before = zmalloc_used_memory();
    for (uint64_t i = 0; i < 100000; i++) {
        store.keys.push_back(i);
    }
    size_t after_keys = zmalloc_used_memory();
    for (uint64_t i = 0; i < 100000; i++) zsettab8Add(t, store.hashKey(i), i);
    zsettab8RehashSteps(t, 1 << 30);
    size_t used = zmalloc_used_memory() - after_keys;
    (void)before;
    EXPECT_NEAR((double)used, (double)zsettab8MemUsage(t), 4096.0);
}

/* ---- benchmark (disabled by default): ZSETTAB_BENCH=1 --gtest_also_run_disabled_tests --gtest_filter=*Bench* ---- */

#pragma GCC optimize("O2")
namespace {
struct Rec {
    uint64_t key;
    uint64_t pad[3]; /* 32 byte record like a short member plus score */
};
static uint64_t mix(uint64_t x) {
    x += 0x9E3779B97F4A7C15ull;
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ull;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebull;
    x ^= x >> 31;
    return x;
}
static const void *recKey(const void *e) {
    return &((const Rec *)e)->key;
}
static uint64_t keyHash(const void *k) {
    return mix(*(const uint64_t *)k);
}
static int keyCmp(const void *a, const void *b) {
    return *(const uint64_t *)a == *(const uint64_t *)b;
}
static uint64_t recHash(void *ctx, uint64_t h) {
    return mix(((Rec *)ctx)[h].key);
}
static bool recEq(void *ctx, uint64_t h, const void *key) {
    return ((Rec *)ctx)[h].key == *(const uint64_t *)key;
}
static void recPrefetch(void *ctx, uint64_t h) {
    __builtin_prefetch(&((Rec *)ctx)[h]);
}
static double nowNs() {
    return (double)std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
} // namespace

TEST(ZsetTabBench, DISABLED_compare) {
    const char *env = getenv("ZSETTAB_BENCH_SIZES");
    std::vector<size_t> sizes;
    {
        std::string s = env ? env : "200,1000,100000,1000000";
        size_t p = 0;
        while (p < s.size()) {
            size_t q = s.find(',', p);
            if (q == std::string::npos) q = s.size();
            sizes.push_back(strtoull(s.substr(p, q - p).c_str(), nullptr, 10));
            p = q + 1;
        }
    }
    int repeats = getenv("ZSETTAB_BENCH_REPEATS") ? atoi(getenv("ZSETTAB_BENCH_REPEATS")) : 5;
    monotonicInit();
    init_genrand64(777);
    printf("RESULT,n,table,bytes_per_elem,find_hit_ns,find_miss_ns,find_hit_batch_ns,find_miss_batch_ns,add_ns,delete_ns,delete_batch_ns\n");
    for (size_t n : sizes) {
        std::vector<Rec> recs(n);
        std::vector<uint64_t> miss_keys(n);
        for (size_t i = 0; i < n; i++) {
            recs[i].key = mix(i * 2 + 1) | 1; /* odd: hits */
            recs[i].pad[0] = recs[i].pad[1] = recs[i].pad[2] = 0;
            miss_keys[i] = mix(i * 2 + 7) & ~1ull; /* even: misses */
        }
        std::vector<uint64_t> order(n);
        for (size_t i = 0; i < n; i++) order[i] = (uint64_t)i;
        Rng rng(5);
        shuffleVec(order, rng);
        size_t ops = n < 200000 ? 200000 : (n > 2000000 ? 2000000 : n);

        for (int variant = 0; variant < 2; variant++) {
            std::vector<double> bytes, hit, miss, hitb, missb, addns, delns, delb;
            for (int rep = 0; rep < repeats; rep++) {
                size_t base_mem = zmalloc_used_memory();
                hashtableType ht_type = {};
                ht_type.entryGetKey = recKey;
                ht_type.hashFunction = keyHash;
                ht_type.keyCompare = keyCmp;
                hashtable *ht = nullptr;
                zsettab8Type zt_type = {recHash, recEq, recPrefetch};
                zsettab8 *zt = nullptr;
                double t0 = nowNs();
                if (variant == 0) {
                    ht = hashtableCreate(&ht_type);
                    for (size_t i = 0; i < n; i++) hashtableAdd(ht, &recs[order[i]]);
                    while (hashtableRehashMicroseconds(ht, 1000000)) {
                    }
                } else {
                    zt = zsettab8Create(&zt_type, recs.data());
                    for (size_t i = 0; i < n; i++) zsettab8Add(zt, mix(recs[order[i]].key), order[i]);
                    zsettab8RehashSteps(zt, 1 << 30);
                }
                double t1 = nowNs();
                addns.push_back((t1 - t0) / n);
                bytes.push_back((double)(zmalloc_used_memory() - base_mem) / n);
                if (variant == 1 && rep == 0)
                    printf("INFO,%zu,buckets=%zu,spillbuckets=%zu,spilled=%zu,stash=%zu,fill=%.3f,memusage_per_elem=%.3f\n", n, zsettab8Buckets(zt),
                           zsettab8SpillBuckets(zt), zsettab8Spilled(zt), zsettab8StashSize(zt), (double)n / (zsettab8Buckets(zt) * 6.0),
                           (double)zsettab8MemUsage(zt) / n);

                std::vector<uint64_t> probe_v(ops);
                uint64_t *probe = probe_v.data();
                Rec *recp = recs.data();
                uint64_t *missp = miss_keys.data();
                for (size_t i = 0; i < ops; i++) probe[i] = (uint64_t)(rng() % n);
                size_t sink = 0;
                /* serial hit */
                t0 = nowNs();
                for (size_t i = 0; i < ops; i++) {
                    uint64_t k = recp[probe[i]].key;
                    if (variant == 0) {
                        void *e;
                        sink += hashtableFind(ht, &k, &e) ? ((Rec *)e)->pad[0] + 1 : 0;
                    } else {
                        uint64_t h;
                        sink += zsettab8Find(zt, mix(k), &k, &h) ? recp[h].pad[0] + 1 : 0;
                    }
                }
                hit.push_back((nowNs() - t0) / ops);
                /* serial miss */
                t0 = nowNs();
                for (size_t i = 0; i < ops; i++) {
                    uint64_t k = missp[probe[i]];
                    if (variant == 0) {
                        void *e;
                        sink += hashtableFind(ht, &k, &e);
                    } else {
                        uint64_t h;
                        sink += zsettab8Find(zt, mix(k), &k, &h);
                    }
                }
                miss.push_back((nowNs() - t0) / ops);
                /* batched hit and miss, 16 at a time */
                for (int mode = 0; mode < 2; mode++) {
                    t0 = nowNs();
                    for (size_t i = 0; i + 16 <= ops; i += 16) {
                        uint64_t keys[16];
                        const void *kp[16];
                        uint64_t hs[16];
                        for (int j = 0; j < 16; j++) {
                            keys[j] = mode == 0 ? recp[probe[i + j]].key : missp[probe[i + j]];
                            kp[j] = &keys[j];
                            hs[j] = mix(keys[j]);
                        }
                        if (variant == 0) {
                            void *found[16];
                            sink += hashtableFindBatch(ht, 16, kp, found);
                        } else {
                            uint64_t handles[16];
                            sink += zsettab8FindBatch(zt, 16, hs, kp, handles);
                        }
                    }
                    (mode == 0 ? hitb : missb).push_back((nowNs() - t0) / (ops / 16 * 16));
                }
                /* serial delete of all keys, then batched delete of the same set again */
                std::vector<uint64_t> del(n);
                for (size_t i = 0; i < n; i++) del[i] = order[i];
                shuffleVec(del, rng);
                size_t half = n / 2;
                t0 = nowNs();
                for (size_t i = 0; i < half; i++) {
                    uint64_t k = recs[del[i]].key;
                    if (variant == 0) hashtableDelete(ht, &k);
                    else zsettab8Delete(zt, mix(k), &k, nullptr);
                }
                delns.push_back((nowNs() - t0) / half);
                t0 = nowNs();
                size_t done = 0;
                for (size_t i = half; i + 16 <= n; i += 16) {
                    if (variant == 0) {
                        for (int j = 0; j < 16; j++) {
                            uint64_t k = recs[del[i + j]].key;
                            hashtableDelete(ht, &k);
                        }
                    } else {
                        uint64_t hs[16];
                        uint64_t hd[16];
                        for (int j = 0; j < 16; j++) {
                            hd[j] = del[i + j];
                            hs[j] = mix(recs[hd[j]].key);
                        }
                        zsettab8DeleteHandleBatch(zt, 16, hs, hd);
                    }
                    done += 16;
                }
                delb.push_back(done ? (nowNs() - t0) / done : 0);
                if (sink == 12345) printf("x");
                if (variant == 0) hashtableRelease(ht);
                else zsettab8Release(zt);
            }
            auto med = [](std::vector<double> v) {
                std::sort(v.begin(), v.end());
                return v[v.size() / 2];
            };
            printf("RESULT,%zu,%s,%.3f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f\n", n, variant == 0 ? "hashtable" : "zsettab", med(bytes), med(hit), med(miss),
                   med(hitb), med(missb), med(addns), med(delns), med(delb));
            fflush(stdout);
        }
    }
}
