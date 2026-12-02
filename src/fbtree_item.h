/* Item records of the feature B-tree (records embedded in the leaves).
 *
 * An item handle points at the first byte of the KEY data of a record. The
 * key is [8 B sortable score][member] for zsets (keys of 8 bytes or more) or
 * any bytes (shorter keys, tests). The key data is preceded by a header that
 * is compatible with the sds flags byte, so the zset hashtable callbacks can
 * tell stored items from plain lookup keys by the type bits of handle[-1]:
 *
 *   short:  [flags][data]            flags = (keylen - 8) << 3 | 5,  8 <= keylen <= 39
 *   long:   [L][flags][data]         flags = 7, L = keylen (0..254, not 0xFF)
 *   escape: [0xFF][flags][15 B]      flags = 7; the 8 B sds pointer to the key
 *                                    sits at the first 8-aligned address at or
 *                                    after the handle (fbtEscOff), so that a
 *                                    conservative pointer scan (LeakSanitizer)
 *                                    sees it; the record is always 17 B
 *
 * The stored bytes of a record are its key bytes. This is the only record
 * codec built by default (the raw codec): [8 B sortable score][member].
 *
 * Compile-time option, for the encoding experiments only and off in this
 * series: -DFBTREE_SCORE_CODEC_COMPACT selects a codec with a compact score
 * field. The code of that codec sits between #ifdef lines; the callers use
 * only the record functions of this file. The rest of this comment describes
 * that codec.
 *
 * Data of a key with keylen >= 8 is [score field][member, keylen - 8 bytes].
 * The score field is 8 raw bytes (the big-endian sortable form) unless its
 * first byte b0 is a tag byte (0xF0..0xFF or 0x00..0x0F, magnitudes of 2^769
 * and more, or garbage bytes in tests). Then the field is compact:
 *
 *   0xF0+n   n bytes (n = 0..6), non-negative integer, big endian magnitude
 *   0x00+n   n bytes (n = 0..6), negative integer, n = 0 is -0.0
 *   0xFF     8 raw bytes follow (a raw score whose b0 is a tag byte)
 *
 * The decoded score is the same 8 bytes in every form. A key with keylen < 8
 * (long header, L < 8) has no score field: its data are the key bytes.
 *
 * sds type values 5, 6 and 7 are unused by sds.h (a plain sds has type 0..4),
 * so a stored item is never mistaken for a lookup key.
 *
 * Items live inside leaf nodes (interior pointers). Detached items (popped
 * items, fbtreeItemCreateDetached) use the same record in a zmalloc block, so
 * every reader decodes both kinds the same way. A detached item always has
 * the 0xFF raw form, so its 8 score bytes can be rewritten in place.
 *
 * No handle is an sds. Never call sdslen() on a handle.
 *
 * The member table of a zset (zset_table.h) stores the handle. */

#ifndef FBTREE_ITEM_H
#define FBTREE_ITEM_H

#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include "sds.h"

#define FBTREE_ITEM_ESC 0xFF
#define FBTREE_ITEM_TYPE_SHORT 5
#define FBTREE_ITEM_TYPE_LONG 7
#define FBTREE_ITEM_SHORT_MIN_KEY 8
#define FBTREE_ITEM_SHORT_MAX_KEY (FBTREE_ITEM_SHORT_MIN_KEY + 31)
#ifndef FBTREE_EMBED_MAX_KEY
/* Largest key (8 B score + member) stored inline. 135 = members up to 127 B;
 * longer members escape to an sds outside the leaf. */
#define FBTREE_EMBED_MAX_KEY 135
#endif
static_assert(FBTREE_EMBED_MAX_KEY >= FBTREE_ITEM_SHORT_MAX_KEY && FBTREE_EMBED_MAX_KEY < FBTREE_ITEM_ESC,
              "embed limit must fit the length byte");

/* Largest record: 2 B header, 8 B score, member (+1 B raw tag with the compact
 * codec; the buffers keep that slack in both builds). */
#define FBTREE_ITEM_MAX_RECORD (2 + 1 + FBTREE_EMBED_MAX_KEY)
/* An escape record: 2 B header, then 15 B that hold the 8 B pointer at the
 * 8-aligned offset (0..7 from the handle). */
#define FBTREE_ITEM_ESC_RECORD (2 + 7 + 8)
/* Buffer for a decoded (contiguous) embedded key. */
#define FBTREE_ITEM_KEYBUF (FBTREE_EMBED_MAX_KEY + 1)

#define FBTREE_SCORE_BYTES 8

/* Header bytes before the key, for a key length. */
static inline size_t fbtreeItemHdrForKey(size_t keylen) {
    return (keylen >= FBTREE_ITEM_SHORT_MIN_KEY && keylen <= FBTREE_ITEM_SHORT_MAX_KEY) ? 1 : 2;
}

static inline int fbtreeItemIsShort(const char *item) {
    return ((unsigned char)item[-1] & 7) == FBTREE_ITEM_TYPE_SHORT;
}
static inline int fbtreeItemIsEscape(const char *item) {
    return !fbtreeItemIsShort(item) && (unsigned char)item[-2] == FBTREE_ITEM_ESC;
}
/* Offset of the sds pointer from an escape handle: the first 8-aligned address. */
static inline size_t fbtEscOff(const char *item) {
    return (size_t)(-(uintptr_t)item) & 7;
}
static inline sds fbtreeItemEscapeSds(const char *item) {
    sds s;
    memcpy(&s, item + fbtEscOff(item), sizeof(s));
    return s;
}
static inline void fbtreeItemSetEscapeSds(char *item, sds s) {
    memcpy(item + fbtEscOff(item), &s, sizeof(s));
}
/* Copy a record of `sz` bytes whose handle is `src` (header `hdr` bytes before
 * it) to the record start `dst_rec`, which may overlap the source. An escape
 * record gets its pointer re-placed at the aligned offset of the new handle. */
static inline void fbtreeItemCopyRecord(char *dst_rec, const char *src, size_t hdr, size_t sz) {
    int esc = hdr == 2 && (unsigned char)src[-2] == FBTREE_ITEM_ESC;
    sds s = esc ? fbtreeItemEscapeSds(src) : NULL;
    memmove(dst_rec, src - hdr, sz);
    if (esc) fbtreeItemSetEscapeSds(dst_rec + 2, s);
}
/* True for a stored record handle, false for a plain lookup sds. */
static inline int fbtreeItemIsStored(const char *p) {
    unsigned char t = (unsigned char)p[-1] & 7;
    return t == FBTREE_ITEM_TYPE_SHORT || t == FBTREE_ITEM_TYPE_LONG;
}

/* ---- score field codec (host order sortable value x <-> bytes) ---- */

static inline uint64_t fbtLoadBE(const char *p, int n) {
    uint64_t v = 0;
    for (int i = 0; i < n; i++) v = (v << 8) | (unsigned char)p[i];
    return v;
}
/* Big endian value of n bytes, n = 0..8, reading only those bytes. */
static inline uint64_t fbtLoadBEn(const char *p, int n) {
    if (n >= 4) {
        uint32_t a, b;
        memcpy(&a, p, 4);
        memcpy(&b, p + n - 4, 4);
        return ((uint64_t)__builtin_bswap32(a) << (8 * (n - 4))) | __builtin_bswap32(b);
    }
    if (n == 0) return 0;
    uint32_t v = ((uint32_t)(unsigned char)p[0] << 16) | ((uint32_t)(unsigned char)p[n / 2] << 8) | (unsigned char)p[n - 1];
    return v >> (8 * (3 - n));
}
static inline void fbtStoreBE(char *p, uint64_t v, int n) {
    for (int i = n - 1; i >= 0; i--) {
        p[i] = (char)(v & 0xFF);
        v >>= 8;
    }
}
static inline uint64_t fbtLoadBE8(const char *p) {
    uint64_t v;
    memcpy(&v, p, 8);
    return __builtin_bswap64(v);
}
static inline void fbtStoreBE8(char *p, uint64_t v) {
    v = __builtin_bswap64(v);
    memcpy(p, &v, 8);
}

#ifdef FBTREE_SCORE_CODEC_COMPACT
/* b0 is a tag byte (compact or raw-tag field) iff this is true. */
static inline int fbtIsTag(unsigned char b0) {
    return (unsigned char)(b0 + 0x10) < 0x20;
}
/* Length of the score field by its first byte b0: one load, no branch. 0 = invalid. */
#define FBT_R8 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8
#define FBT_R8X4 FBT_R8, FBT_R8, FBT_R8, FBT_R8
static const unsigned char fbtFieldLenByB0[256] = {
    /* 0x00..0x07: -int n = 0..7, 0x08..0x0F unused */ 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 0,
    /* 0x10..0xEF: 14 rows of 16 */ FBT_R8X4, FBT_R8X4, FBT_R8X4, FBT_R8, FBT_R8,
    /* 0xF0..0xF7: +int n = 0..7, 0xF8..0xFE unused, 0xFF raw tag */ 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 9,
};
static inline size_t fbtFieldLen(const char *p) {
    return fbtFieldLenByB0[(unsigned char)p[0]];
}

/* Decode a score field (tag form or raw) to the host order sortable value. */
static uint64_t fbtFieldDecodeFull(const char *p) {
    unsigned char b0 = (unsigned char)p[0];
    unsigned char t = (unsigned char)(b0 + 0x10);
    if (__builtin_expect(t >= 0x20, 1)) return fbtLoadBE8(p);
    if (t < 8) { /* non-negative integer, n = t magnitude bytes */
        uint64_t mag = fbtLoadBEn(p + 1, t);
        if (mag == 0) return 1ULL << 63;
        int k = 63 - __builtin_clzll(mag);
        uint64_t mant = (mag << (52 - k)) & ((1ULL << 52) - 1);
        uint64_t bits = ((uint64_t)(k + 1023) << 52) | mant;
        return bits ^ (1ULL << 63);
    }
    if (t == 15) return fbtLoadBE8(p + 1); /* raw tag */
    if (t >= 16 && t < 24) { /* negative integer, n = t - 16 */
        int n = (int)t - 16;
        uint64_t mag = fbtLoadBEn(p + 1, n);
        if (mag == 0) return 0x7FFFFFFFFFFFFFFFULL; /* -0.0 */
        int k = 63 - __builtin_clzll(mag);
        uint64_t mant = (mag << (52 - k)) & ((1ULL << 52) - 1);
        uint64_t bits = ((uint64_t)(k + 1023) << 52) | mant | (1ULL << 63);
        return ~bits;
    }
    return 0; /* invalid tag: never written */
}

/* Raw and non-negative integer forms inline, every other form out of line. */
static inline __attribute__((always_inline)) uint64_t fbtFieldDecode(const char *p) {
    unsigned char t = (unsigned char)((unsigned char)p[0] + 0x10);
    if (__builtin_expect(t >= 0x20, 1)) return fbtLoadBE8(p);
    if (t < 8) {
        uint64_t mag = fbtLoadBEn(p + 1, t);
        if (mag == 0) return 1ULL << 63;
        int k = 63 - __builtin_clzll(mag);
        uint64_t mant = (mag << (52 - k)) & ((1ULL << 52) - 1);
        return (((uint64_t)(k + 1023) << 52) | mant) ^ (1ULL << 63);
    }
    return fbtFieldDecodeFull(p);
}

/* Encode the host order sortable value x. Writes at most 9 bytes to out and
 * returns the length. When compact is 0 the raw form is written (8 bytes, or
 * [0xFF] + 8 when the first byte is a tag byte). With keep_tag set, the
 * [0xFF] raw form is always written (detached items). */
static inline size_t fbtFieldEncode(char *out, uint64_t x, int compact, int keep_tag) {
    if (keep_tag) {
        out[0] = (char)0xFF;
        fbtStoreBE8(out + 1, x);
        return 9;
    }
    if (compact) {
        if (x >> 63) { /* non-negative double: bits = x ^ sign */
            uint64_t bits = x ^ (1ULL << 63);
            if (bits == 0) {
                out[0] = (char)0xF0;
                return 1;
            }
            unsigned e = (unsigned)(bits >> 52); /* sign is 0 */
            if (e >= 1023 && e < 1023 + 48) {
                int k = (int)e - 1023;
                uint64_t mant = bits & ((1ULL << 52) - 1);
                if ((mant & ((1ULL << (52 - k)) - 1)) == 0) {
                    uint64_t mag = (1ULL << k) | (mant >> (52 - k));
                    int n = (64 - __builtin_clzll(mag) + 7) / 8;
                    out[0] = (char)(0xF0 + n);
                    fbtStoreBE(out + 1, mag, n);
                    return 1 + (size_t)n;
                }
            }
        } else { /* negative double */
            uint64_t bits = ~x; /* sign bit set */
            unsigned e = (unsigned)((bits >> 52) & 0x7FF);
            if (e >= 1023 && e < 1023 + 48) {
                int k = (int)e - 1023;
                uint64_t mant = bits & ((1ULL << 52) - 1);
                if ((mant & ((1ULL << (52 - k)) - 1)) == 0) {
                    uint64_t mag = (1ULL << k) | (mant >> (52 - k));
                    int n = (64 - __builtin_clzll(mag) + 7) / 8;
                    out[0] = (char)n; /* 0x00 + n */
                    fbtStoreBE(out + 1, mag, n);
                    return 1 + (size_t)n;
                }
            }
        }
    }
    if (fbtIsTag((unsigned char)(x >> 56))) {
        out[0] = (char)0xFF;
        fbtStoreBE8(out + 1, x);
        return 9;
    }
    fbtStoreBE8(out, x);
    return 8;
}
#endif /* FBTREE_SCORE_CODEC_COMPACT */

/* ---- record access ---- */

/* Key length of an embedded (non-escape) record, from its header. */
static inline size_t fbtItemKeyLen(const char *item) {
    unsigned char f = (unsigned char)item[-1];
    if ((f & 7) == FBTREE_ITEM_TYPE_SHORT) return FBTREE_ITEM_SHORT_MIN_KEY + (f >> 3);
    return (unsigned char)item[-2];
}
/* Bytes of data after the header of an embedded record (keylen minus 8 plus
 * the score field, or keylen for a key shorter than 8). */
static inline size_t fbtItemDataLen(const char *item, size_t kl) {
#ifdef FBTREE_SCORE_CODEC_COMPACT
    if (kl < FBTREE_SCORE_BYTES) return kl;
    return fbtFieldLen(item) + (kl - FBTREE_SCORE_BYTES);
#else
    (void)item;
    return kl; /* the stored bytes are the key bytes */
#endif
}

/* Start of the member bytes and their length. For the zset only (keylen >= 8). */
static inline const char *fbtreeItemMember(const char *item, size_t *len) {
    unsigned char f = (unsigned char)item[-1];
    size_t kl;
    if (__builtin_expect((f & 7) == FBTREE_ITEM_TYPE_SHORT, 1)) {
        kl = FBTREE_ITEM_SHORT_MIN_KEY + (f >> 3);
    } else {
        unsigned char l = (unsigned char)item[-2];
        if (l == FBTREE_ITEM_ESC) {
            sds s = fbtreeItemEscapeSds(item);
            *len = sdslen(s) - FBTREE_SCORE_BYTES;
            return s + FBTREE_SCORE_BYTES;
        }
        kl = l;
    }
    *len = kl - FBTREE_SCORE_BYTES;
#ifdef FBTREE_SCORE_CODEC_COMPACT
    return item + fbtFieldLen(item);
#else
    return item + FBTREE_SCORE_BYTES;
#endif
}
/* Sortable score (host order) of a zset record (keylen >= 8). */
static inline uint64_t fbtreeItemSortable(const char *item) {
    if (!fbtreeItemIsShort(item) && (unsigned char)item[-2] == FBTREE_ITEM_ESC) return fbtLoadBE8(fbtreeItemEscapeSds(item));
#ifdef FBTREE_SCORE_CODEC_COMPACT
    return fbtFieldDecode(item);
#else
    return fbtLoadBE8(item);
#endif
}

static inline double fbtSortableToDouble(uint64_t x) {
    uint64_t bits = (x >> 63) ? (x ^ (1ULL << 63)) : ~x;
    double d;
    memcpy(&d, &bits, sizeof(d));
    return d;
}
/* Score of a zset record as a double. Integer forms convert directly. */
static inline double fbtreeItemScore(const char *item) {
#ifdef FBTREE_SCORE_CODEC_COMPACT
    unsigned char f = (unsigned char)item[-1];
    if (__builtin_expect((f & 7) == FBTREE_ITEM_TYPE_SHORT || (unsigned char)item[-2] != FBTREE_ITEM_ESC, 1)) {
        unsigned char t = (unsigned char)((unsigned char)item[0] + 0x10);
        if (t < 8) return (double)fbtLoadBEn(item + 1, t);
        if (t >= 17 && t < 24) return -(double)fbtLoadBEn(item + 1, t - 16);
    }
#endif
    return fbtSortableToDouble(fbtreeItemSortable(item));
}

/* Contiguous key bytes ([8 B sortable][member]) and length of an item. The
 * result points into the record when its form allows, else into buf, which
 * must hold FBTREE_ITEM_KEYBUF bytes. */
static inline const char *fbtreeItemKeyBuf(const char *item, size_t *len, char *buf) {
    unsigned char f = (unsigned char)item[-1];
    size_t kl;
    if ((f & 7) == FBTREE_ITEM_TYPE_SHORT) {
        kl = FBTREE_ITEM_SHORT_MIN_KEY + (f >> 3);
    } else {
        unsigned char l = (unsigned char)item[-2];
        if (l == FBTREE_ITEM_ESC) {
            sds s = fbtreeItemEscapeSds(item);
            *len = sdslen(s);
            return s;
        }
        kl = l;
        if (kl < FBTREE_SCORE_BYTES) {
            *len = kl;
            return item;
        }
    }
    *len = kl;
#ifdef FBTREE_SCORE_CODEC_COMPACT
    if (__builtin_expect(!fbtIsTag((unsigned char)item[0]), 1)) return item;
    size_t fl = fbtFieldLen(item);
    fbtStoreBE8(buf, fbtFieldDecode(item));
    memcpy(buf + FBTREE_SCORE_BYTES, item + fl, kl - FBTREE_SCORE_BYTES);
    return buf;
#else
    (void)buf; /* the stored bytes are the key bytes: no decode buffer */
    return item;
#endif
}

/* Start of the record (header included) and its size in bytes. */
static inline size_t fbtreeItemHdr(const char *item) {
    return fbtreeItemIsShort(item) ? 1 : 2;
}
static inline const char *fbtreeItemRecordStart(const char *item) {
    return item - fbtreeItemHdr(item);
}
static inline size_t fbtreeItemRecordSize(const char *item) {
    size_t hdr = fbtreeItemHdr(item);
    if (hdr == 1) {
        return 1 + fbtItemDataLen(item, FBTREE_ITEM_SHORT_MIN_KEY + ((unsigned char)item[-1] >> 3));
    }
    unsigned char l = (unsigned char)item[-2];
    if (l == FBTREE_ITEM_ESC) return FBTREE_ITEM_ESC_RECORD;
    return 2 + fbtItemDataLen(item, l);
}

/* Write a record for `key` into rec (FBTREE_ITEM_MAX_RECORD bytes) and return
 * its size. When keylen > FBTREE_EMBED_MAX_KEY, `esc` must be the sds that
 * holds the key (the record takes ownership). mode: 1 = compact score, 0 =
 * raw score, 2 = detached (always [0xFF] + 8 raw bytes). The handle is
 * rec + fbtreeItemHdrForKey(keylen) (rec + 2 for an escape). */
static inline size_t fbtreeItemEncodeRec(char *rec, const char *key, size_t keylen, sds esc, int mode) {
    if (keylen > FBTREE_EMBED_MAX_KEY) {
        rec[0] = (char)FBTREE_ITEM_ESC;
        rec[1] = (char)FBTREE_ITEM_TYPE_LONG;
        memset(rec + 2, 0, FBTREE_ITEM_ESC_RECORD - 2);
        fbtreeItemSetEscapeSds(rec + 2, esc);
        return FBTREE_ITEM_ESC_RECORD;
    }
    size_t hdr = fbtreeItemHdrForKey(keylen);
    if (hdr == 1) {
        rec[0] = (char)(((keylen - FBTREE_ITEM_SHORT_MIN_KEY) << 3) | FBTREE_ITEM_TYPE_SHORT);
    } else {
        rec[0] = (char)keylen;
        rec[1] = (char)FBTREE_ITEM_TYPE_LONG;
    }
    char *d = rec + hdr;
#ifdef FBTREE_SCORE_CODEC_COMPACT
    if (keylen < FBTREE_SCORE_BYTES) {
        memcpy(d, key, keylen);
        return hdr + keylen;
    }
    uint64_t x = fbtLoadBE8(key);
    size_t fl = fbtFieldEncode(d, x, mode == 1, mode == 2);
    memcpy(d + fl, key + FBTREE_SCORE_BYTES, keylen - FBTREE_SCORE_BYTES);
    return hdr + fl + (keylen - FBTREE_SCORE_BYTES);
#else
    (void)mode; /* the stored bytes are the key bytes in every mode */
    memcpy(d, key, keylen);
    return hdr + keylen;
#endif
}

#endif /* FBTREE_ITEM_H */
