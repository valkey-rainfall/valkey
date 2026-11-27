#include "valkeymodule.h"

#include <string.h>
#include <assert.h>
#include <unistd.h>

typedef struct {
    size_t nkeys;
} scan_strings_pd;

void scan_strings_callback(ValkeyModuleCtx *ctx, ValkeyModuleString* keyname, ValkeyModuleKey* key, void *privdata) {
    scan_strings_pd* pd = privdata;
    int was_opened = 0;
    if (!key) {
        key = ValkeyModule_OpenKey(ctx, keyname, VALKEYMODULE_READ);
        was_opened = 1;
    }

    if (ValkeyModule_KeyType(key) == VALKEYMODULE_KEYTYPE_STRING) {
        size_t len;
        char * data = ValkeyModule_StringDMA(key, &len, VALKEYMODULE_READ);
        ValkeyModule_ReplyWithArray(ctx, 2);
        ValkeyModule_ReplyWithString(ctx, keyname);
        ValkeyModule_ReplyWithStringBuffer(ctx, data, len);
        pd->nkeys++;
    }
    if (was_opened)
        ValkeyModule_CloseKey(key);
}

int scan_strings(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc)
{
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    scan_strings_pd pd = {
        .nkeys = 0,
    };

    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);

    ValkeyModuleScanCursor* cursor = ValkeyModule_ScanCursorCreate();
    while(ValkeyModule_Scan(ctx, cursor, scan_strings_callback, &pd));
    ValkeyModule_ScanCursorDestroy(cursor);

    ValkeyModule_ReplySetArrayLength(ctx, pd.nkeys);
    return VALKEYMODULE_OK;
}

typedef struct {
    ValkeyModuleCtx *ctx;
    size_t nreplies;
} scan_key_pd;

void scan_key_callback(ValkeyModuleKey *key, ValkeyModuleString* field, ValkeyModuleString* value, void *privdata) {
    VALKEYMODULE_NOT_USED(key);
    scan_key_pd* pd = privdata;
    ValkeyModule_ReplyWithArray(pd->ctx, 2);
    size_t fieldCStrLen;

    // The implementation of ValkeyModuleString is robj with lots of encodings.
    // We want to make sure the robj that passes to this callback in
    // String encoded, this is why we use ValkeyModule_StringPtrLen and
    // ValkeyModule_ReplyWithStringBuffer instead of directly use
    // ValkeyModule_ReplyWithString.
    const char* fieldCStr = ValkeyModule_StringPtrLen(field, &fieldCStrLen);
    ValkeyModule_ReplyWithStringBuffer(pd->ctx, fieldCStr, fieldCStrLen);
    if(value){
        size_t valueCStrLen;
        const char* valueCStr = ValkeyModule_StringPtrLen(value, &valueCStrLen);
        ValkeyModule_ReplyWithStringBuffer(pd->ctx, valueCStr, valueCStrLen);
    } else {
        ValkeyModule_ReplyWithNull(pd->ctx);
    }

    pd->nreplies++;
}

int scan_key(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc)
{
    if (argc != 2) {
        ValkeyModule_WrongArity(ctx);
        return VALKEYMODULE_OK;
    }
    scan_key_pd pd = {
        .ctx = ctx,
        .nreplies = 0,
    };

    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    if (!key) {
        ValkeyModule_ReplyWithError(ctx, "not found");
        return VALKEYMODULE_OK;
    }

    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_ARRAY_LEN);

    ValkeyModuleScanCursor* cursor = ValkeyModule_ScanCursorCreate();
    while(ValkeyModule_ScanKey(key, cursor, scan_key_callback, &pd));
    ValkeyModule_ScanCursorDestroy(cursor);

    ValkeyModule_ReplySetArrayLength(ctx, pd.nreplies);
    ValkeyModule_CloseKey(key);
    return VALKEYMODULE_OK;
}

/* scan.scan_key_mutate <zset key> del|update|add: ScanKey over a sorted set with a
 * callback that changes the key while the scan runs (the ScanKey contract says
 * deleting the current element is safe). del: ZsetRem the current member,
 * except members named "keep*" (an emptied key is deleted by the server, and
 * deleting the key under the scan is not covered by the contract). update: ZsetAdd the current member with score + 1. add: ZsetAdd a new member
 * "<member>+" with the same score (grows the table under the scan). Replies with
 * the number of callbacks. */
typedef struct {
    int mode;
    size_t ncalls;
    size_t stale; /* del: callbacks for a member that was already gone (a duplicate) */
} scan_key_mutate_pd;

void scan_key_mutate_callback(ValkeyModuleKey *key, ValkeyModuleString *field, ValkeyModuleString *value, void *privdata) {
    scan_key_mutate_pd *pd = privdata;
    pd->ncalls++;
    if (pd->mode == 0) {
        size_t flen;
        const char *f = ValkeyModule_StringPtrLen(field, &flen);
        if (flen >= 4 && !memcmp(f, "keep", 4)) return;
        int deleted = 0;
        ValkeyModule_ZsetRem(key, field, &deleted);
        if (!deleted) pd->stale++;
    } else {
        size_t len;
        const char *v = ValkeyModule_StringPtrLen(value, &len);
        double score = strtod(v, NULL);
        if (pd->mode == 1) {
            ValkeyModule_ZsetAdd(key, score + 1, field, NULL);
        } else {
            size_t flen;
            const char *f = ValkeyModule_StringPtrLen(field, &flen);
            ValkeyModuleString *nf = ValkeyModule_CreateStringPrintf(NULL, "%.*s+", (int)flen, f);
            ValkeyModule_ZsetAdd(key, score, nf, NULL);
            ValkeyModule_FreeString(NULL, nf);
        }
    }
}

int scan_key_mutate(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) {
        ValkeyModule_WrongArity(ctx);
        return VALKEYMODULE_OK;
    }
    const char *m = ValkeyModule_StringPtrLen(argv[2], NULL);
    scan_key_mutate_pd pd = {.mode = !strcmp(m, "del") ? 0 : !strcmp(m, "update") ? 1 : 2, .ncalls = 0, .stale = 0};
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (ValkeyModule_KeyType(key) != VALKEYMODULE_KEYTYPE_ZSET) {
        ValkeyModule_CloseKey(key);
        ValkeyModule_ReplyWithError(ctx, "not a zset");
        return VALKEYMODULE_OK;
    }
    ValkeyModuleScanCursor *cursor = ValkeyModule_ScanCursorCreate();
    while (ValkeyModule_ScanKey(key, cursor, scan_key_mutate_callback, &pd));
    ValkeyModule_ScanCursorDestroy(cursor);
    ValkeyModule_CloseKey(key);
    if (pd.stale) {
        ValkeyModule_ReplyWithErrorFormat(ctx, "ERR %zu callbacks for members that were already deleted", pd.stale);
    } else {
        ValkeyModule_ReplyWithLongLong(ctx, pd.ncalls);
    }
    return VALKEYMODULE_OK;
}

typedef struct {
    ValkeyModuleCtx *ctx;
    size_t nreplies;
} scan_key_raw_pd;

void scan_key_raw_callback(ValkeyModuleKey *key, const char* field, size_t field_len, const char* value, size_t value_len, void *privdata) {
    VALKEYMODULE_NOT_USED(key);
    scan_key_raw_pd* pd = privdata;
    ValkeyModule_ReplyWithArray(pd->ctx, 2);

    // The callback delivers borrowed (const char*, size_t) byte ranges instead of
    // a ValkeyModuleString, so we reply with the raw buffers directly.
    ValkeyModule_ReplyWithStringBuffer(pd->ctx, field, field_len);
    if(value){
        ValkeyModule_ReplyWithStringBuffer(pd->ctx, value, value_len);
    } else {
        ValkeyModule_ReplyWithNull(pd->ctx);
    }

    pd->nreplies++;
}

int scan_key_raw(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc)
{
    if (argc != 2) {
        ValkeyModule_WrongArity(ctx);
        return VALKEYMODULE_OK;
    }
    scan_key_raw_pd pd = {
        .ctx = ctx,
        .nreplies = 0,
    };

    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    if (!key) {
        ValkeyModule_ReplyWithError(ctx, "not found");
        return VALKEYMODULE_OK;
    }

    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_ARRAY_LEN);

    ValkeyModuleScanCursor* cursor = ValkeyModule_ScanCursorCreate();
    while(ValkeyModule_ScanKeyRawBorrowed(key, cursor, scan_key_raw_callback, &pd));
    ValkeyModule_ScanCursorDestroy(cursor);

    ValkeyModule_ReplySetArrayLength(ctx, pd.nreplies);
    ValkeyModule_CloseKey(key);
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    if (ValkeyModule_Init(ctx, "scan", 1, VALKEYMODULE_APIVER_1)== VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, "scan.scan_strings", scan_strings, "", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, "scan.scan_key", scan_key, "", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, "scan.scan_key_raw", scan_key_raw, "", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, "scan.scan_key_mutate", scan_key_mutate, "write", 1, 1, 1) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}


