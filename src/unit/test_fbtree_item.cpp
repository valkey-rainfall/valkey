/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Differential test of the record score codec (fbtree_item.h) against the
 * raw 8 byte sortable form: every form decodes to the same value, the
 * compact form keeps the order of the raw form, and a record built from a
 * key reads back the same key, member and score in every header form. */

#include "generated_wrappers.hpp"

#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstring>

extern "C" {
#include "fbtree_item.h"
}

extern bool accurate;

namespace {

#ifdef FBTREE_SCORE_CODEC_COMPACT
/* Exact comparisons on purpose: the codec must keep the double bit for bit. */
static bool isZero(double d) {
    return std::fpclassify(d) == FP_ZERO;
}
static bool sameDouble(double a, double b) {
    return std::memcmp(&a, &b, sizeof(a)) == 0 || (isZero(a) && isZero(b));
}

static uint64_t toSortable(double d) {
    if (isZero(d)) d = 0.0; /* -0.0 and 0.0 share one form */
    uint64_t b;
    memcpy(&b, &d, 8);
    return (b >> 63) ? ~b : (b ^ (1ULL << 63));
}

static double fromSortable(uint64_t x) {
    uint64_t b = (x >> 63) ? (x ^ (1ULL << 63)) : ~x;
    double d;
    memcpy(&d, &b, 8);
    return d;
}
#endif

/* xorshift64, fixed seed: the same values in every run. */
static uint64_t rng_state = 88172645463325252ULL;
static uint64_t rnd(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

#ifdef FBTREE_SCORE_CODEC_COMPACT
/* Encodes x in the compact, raw and raw-with-tag forms and checks that each
 * decodes to x with the length the codec reports; then builds a record with
 * the key [x][abcde] and reads it back. Returns the compact field length. */
static size_t checkScore(uint64_t x) {
    char buf[16];
    size_t n = fbtFieldEncode(buf, x, 1, 0);
    EXPECT_GE(n, 1u);
    EXPECT_LE(n, 9u);
    EXPECT_EQ(fbtFieldLen(buf), n);
    EXPECT_EQ(fbtFieldDecode(buf), x);
    char raw[16];
    size_t n0 = fbtFieldEncode(raw, x, 0, 0);
    EXPECT_EQ(fbtFieldLen(raw), n0);
    EXPECT_EQ(fbtFieldDecode(raw), x);
    size_t n2 = fbtFieldEncode(raw, x, 0, 1);
    EXPECT_EQ(n2, 9u);
    EXPECT_EQ(fbtFieldLen(raw), 9u);
    EXPECT_EQ(fbtFieldDecode(raw), x);

    char key[8], k[13], rec[200];
    fbtStoreBE8(key, x);
    memcpy(k, key, 8);
    memcpy(k + 8, "abcde", 5);
    size_t rs = fbtreeItemEncodeRec(rec, k, 13, NULL, 1);
    const char *h = rec + fbtreeItemHdrForKey(13);
    EXPECT_EQ(fbtreeItemRecordSize(h), rs);
    char kb[FBTREE_ITEM_KEYBUF];
    size_t kl;
    const char *kp = fbtreeItemKeyBuf(h, &kl, kb);
    EXPECT_EQ(kl, 13u);
    EXPECT_EQ(memcmp(kp, k, 13), 0);
    size_t ml;
    const char *m = fbtreeItemMember(h, &ml);
    EXPECT_EQ(ml, 5u);
    EXPECT_EQ(memcmp(m, "abcde", 5), 0);
    EXPECT_EQ(fbtreeItemSortable(h), x);
    return n;
}

TEST(FbtreeItemTest, score_codec_special_values) {
    const double sp[] = {0.0, -0.0, 1, -1, 0.5, -0.5, 2, 3, 255, 256, 65535, 65536, 1e6, 4294967295.0, 4294967296.0,
                         1099511627775.0, 1099511627776.0, 281474976710655.0, 281474976710656.0, 281474976710657.0,
                         9007199254740992.0, 9007199254740991.0, 9007199254740993.0, 1.7e12, 1.7e9, -1.7e12,
                         DBL_MAX, -DBL_MAX, DBL_MIN, -DBL_MIN, 4.9e-324, -4.9e-324, INFINITY, -INFINITY,
                         1e300, -1e300, 1e-300, 0.1, -0.1, 19.99, 1.5, -1.5, 1024.25, 0x1p769, 0x1p-769, -0x1p769, 0x1p768,
                         0x1.fffffffffffffp1023, 0x1p1000, -0x1p1000};
    for (size_t i = 0; i < sizeof(sp) / sizeof(sp[0]); i++) {
        checkScore(toSortable(sp[i]));
        checkScore(toSortable(sp[i]) + 1);
        checkScore(toSortable(sp[i]) - 1);
    }
    /* Integers around every power of two up to 2^69: the compact form covers
     * magnitudes below 2^48, the raw form the rest. */
    for (int e = 0; e < 70; e++) {
        for (int d = -2; d <= 2; d++) {
            double v = ldexp(1.0, e) + d;
            size_t n = checkScore(toSortable(v));
            checkScore(toSortable(-v));
            if (e < 48 && d == 0) {
                EXPECT_LT(n, 8u) << "2^" << e << " should take a compact field";
            }
        }
    }
}

TEST(FbtreeItemTest, score_codec_random_values) {
    long iters = accurate ? 3000000 : 200000;
    long compact = 0;
    for (long i = 0; i < iters; i++) {
        uint64_t r = rnd();
        checkScore(r);
        int sh = (int)(rnd() % 64);
        checkScore(r >> sh);
        checkScore(r << sh);
        checkScore(~(r >> sh));
        if (checkScore(toSortable((double)(int64_t)(r >> (rnd() % 64)))) < 8) compact++;
        checkScore(toSortable(-(double)(int64_t)(r >> (rnd() % 64))));
    }
    /* Most random integers below 2^63 have a magnitude below 2^48 after the
     * random shift, so a good share of them must take the compact form. */
    EXPECT_GT(compact, iters / 2);
}

/* The compact form keeps the order of the raw form: for an integer a and any
 * double b, the decoded fields compare as the doubles do. */
TEST(FbtreeItemTest, score_codec_keeps_order) {
    long iters = accurate ? 2000000 : 200000;
    for (long i = 0; i < iters; i++) {
        double a = (double)(int64_t)(rnd() >> (rnd() % 64)), b = fromSortable(rnd());
        if (std::isnan(b)) continue;
        if (rnd() & 1) a = -a;
        char x[16], y[16];
        fbtFieldEncode(x, toSortable(a), 1, 0);
        fbtFieldEncode(y, toSortable(b), 1, 0);
        uint64_t dx = fbtFieldDecode(x), dy = fbtFieldDecode(y);
        ASSERT_TRUE(sameDouble(fromSortable(dx), a)) << a;
        ASSERT_TRUE(((dx < dy) == (a < b)) || sameDouble(a, b)) << a << " vs " << b;
    }
}

#endif /* FBTREE_SCORE_CODEC_COMPACT */

/* Every key length 0..40 with every first byte (the tag byte values among
 * them) in the three record modes reads back the same key. With the raw
 * codec the stored bytes are the key bytes, so the record size is the header
 * plus the key length. */
TEST(FbtreeItemTest, record_roundtrip_all_first_bytes) {
    for (int kl = 0; kl <= 40; kl++) {
        for (int b0 = 0; b0 < 256; b0++) {
            char k[64], rec[200], kb[FBTREE_ITEM_KEYBUF];
            for (int i = 0; i < kl; i++) k[i] = (char)(i ? rnd() : b0);
            for (int mode = 0; mode < 3; mode++) {
                size_t rs = fbtreeItemEncodeRec(rec, k, kl, NULL, mode);
                const char *h = rec + fbtreeItemHdrForKey(kl);
                ASSERT_EQ(fbtreeItemRecordSize(h), rs) << "keylen " << kl << " b0 " << b0 << " mode " << mode;
#ifndef FBTREE_SCORE_CODEC_COMPACT
                ASSERT_EQ(rs, fbtreeItemHdrForKey(kl) + (size_t)kl);
                if (kl >= 8) {
                    ASSERT_EQ(fbtreeItemSortable(h), fbtLoadBE8(k));
                }
#endif
                size_t l2;
                const char *kp = fbtreeItemKeyBuf(h, &l2, kb);
                ASSERT_EQ(l2, (size_t)kl) << "keylen " << kl << " b0 " << b0 << " mode " << mode;
                ASSERT_EQ(memcmp(kp, k, kl), 0) << "keylen " << kl << " b0 " << b0 << " mode " << mode;
            }
        }
    }
}

} // namespace
