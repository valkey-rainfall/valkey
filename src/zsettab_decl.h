/* Declarations of one width of the compact zset table. Included by zsettab.h
 * once per width with ZT_T, ZT_TYPE, ZT_SCANFN, ZT_NAME and ZT_HANDLE set.
 * No include guard on purpose. */


typedef struct ZT_TYPE {
    /* Full 64-bit hash of the key of the record behind the handle. */
    uint64_t (*hashHandle)(void *ctx, ZT_HANDLE handle);
    /* True if the record behind the handle has the given key. */
    bool (*keyEquals)(void *ctx, ZT_HANDLE handle, const void *key);
    /* Optional: start loading the record behind the handle into the cache. */
    void (*prefetchHandle)(void *ctx, ZT_HANDLE handle);
} ZT_TYPE;

typedef struct ZT_T ZT_T;

ZT_T *ZT_NAME(Create)(const ZT_TYPE *type, void *ctx);
void ZT_NAME(Release)(ZT_T *t);
void ZT_NAME(Empty)(ZT_T *t);
size_t ZT_NAME(Size)(const ZT_T *t);
/* Bytes allocated by the table itself (buckets, stash, struct). */
size_t ZT_NAME(MemUsage)(const ZT_T *t);
size_t ZT_NAME(Buckets)(const ZT_T *t);
bool ZT_NAME(IsRehashing)(const ZT_T *t);
/* Starts loading the home bucket(s) of a hash (both tables while rehashing). */
void ZT_NAME(PrefetchHash)(const ZT_T *t, uint64_t hash);
/* Fork child only: releases the bucket arrays (MADV_DONTNEED); the table must not be used afterwards. */
void ZT_NAME(Dismiss)(ZT_T *t);
/* While paused (counted), lookups and writes do no incremental rehash steps. */
void ZT_NAME(PauseRehashing)(ZT_T *t);
void ZT_NAME(ResumeRehashing)(ZT_T *t);
/* While paused (counted), deletes start no shrink; the last resume runs one shrink check. For a loop
 * of many deletes (ZREM, ZREMRANGEBY*, ZPOP*), as hashtablePauseAutoShrink. */
void ZT_NAME(PauseAutoShrink)(ZT_T *t);
void ZT_NAME(ResumeAutoShrink)(ZT_T *t);
/* The pause counts (0 = not paused), and a direct set for a rebuilt table. */
int ZT_NAME(RehashPaused)(const ZT_T *t);
int ZT_NAME(ShrinkPaused)(const ZT_T *t);
void ZT_NAME(RestorePauseState)(ZT_T *t, int rehash, int shrink);
/* Does up to 'steps' bucket moves of an incremental rehash. Returns true if one is still running. */
bool ZT_NAME(RehashSteps)(ZT_T *t, int steps);
/* Like RehashSteps, but does nothing and returns false while the table is paused. */
bool ZT_NAME(RehashStepsIfUnpaused)(ZT_T *t, int steps);
/* Opaque slot for the owner of zsettabRehashStateHook: the node of this table in its list of
 * rehashing tables (NULL when not listed), so the table leaves the list in O(1). */
void ZT_NAME(SetRehashNode)(ZT_T *t, void *node);
void *ZT_NAME(RehashNode)(const ZT_T *t);
/* Makes room for 'n' entries in total without further resizes. */
bool ZT_NAME(Expand)(ZT_T *t, size_t n);

/* Adds a handle. The caller makes sure the key is not in the table. */
void ZT_NAME(Add)(ZT_T *t, uint64_t hash, ZT_HANDLE handle);
/* Looks up a key. */
bool ZT_NAME(Find)(ZT_T *t, uint64_t hash, const void *key, ZT_HANDLE *handle);
/* Incremental lookup for the key prefetcher (memory_prefetch.c): every step
 * prefetches one line (the home bucket, an overflow bucket or a candidate
 * record) and reads only what the previous step prefetched. Returns true while
 * another step is useful. The home bucket and its two overflow buckets are
 * covered in the table(s) that may hold the key; spill and stash entries are
 * not followed. The result is not reported: the command does the real lookup. */
void ZT_NAME(FindInit)(zsettabFindState *st, ZT_T *t, uint64_t hash, const void *key);
bool ZT_NAME(FindStep)(zsettabFindState *st);
/* Looks up n <= ZSETTAB_BATCH_MAX keys with overlapping cache misses. Sets
 * handles[i] and returns a bit mask of the keys found. */
uint32_t ZT_NAME(FindBatch)(ZT_T *t, int n, const uint64_t *hashes, const void *const *keys, ZT_HANDLE *handles);
/* Deletes the entry with this key, returns its handle in 'handle' if not NULL. */
bool ZT_NAME(Delete)(ZT_T *t, uint64_t hash, const void *key, ZT_HANDLE *handle);
/* Deletes the entry holding exactly this handle. No record is read. */
bool ZT_NAME(DeleteHandle)(ZT_T *t, uint64_t hash, ZT_HANDLE handle);
/* Deletes n <= ZSETTAB_BATCH_MAX handles with overlapping cache misses.
 * Returns the number deleted. The records may already be freed. */
int ZT_NAME(DeleteHandleBatch)(ZT_T *t, int n, const uint64_t *hashes, const ZT_HANDLE *handles);
/* The record moved: replaces the entry old_handle by new_handle. 'hash' is the hash of its key. */
bool ZT_NAME(Replace)(ZT_T *t, uint64_t hash, ZT_HANDLE old_handle, ZT_HANDLE new_handle);
/* Replace for n entries (any n). Returns false if one old handle is missing
 * (the entries before it are replaced). */
bool ZT_NAME(ReplaceBatch)(ZT_T *t, int n, const uint64_t *hashes, const ZT_HANDLE *old_handles, const ZT_HANDLE *new_handles);

typedef void (*ZT_SCANFN)(void *privdata, ZT_HANDLE handle);
/* Scan with a stable cursor. Start with 0, returns 0 when done. The cursor is a position in the 32-bit
 * hash space, so it stays valid across growth, shrink and rehash.
 * Guarantee: an entry present for the whole scan is emitted exactly once, also while a rehash runs or
 * completes between the calls; an entry added or deleted during the scan is emitted at most once.
 * The callback may delete or update entries of this table only when the caller has paused the rehash
 * (zsetTableScan does), so no bucket array moves under the emit loop; it may add entries (a resize
 * that starts inside the callback only allocates the new table, which this call does not read).
 * A deleting callback keeps the guarantee for every entry present for the whole scan, stash entries
 * included (the stash is walked from its end, see tableEmitWindow); a stash entry moved by a delete
 * can be emitted a second time in the same call, which SCAN allows.
 * While two tables are live, the callback may be called with a hash computed from the handle
 * (type->hashHandle), so the records must be readable. */
uint64_t ZT_NAME(Scan)(ZT_T *t, uint64_t cursor, ZT_SCANFN fn, void *privdata);
/* From a Scan callback: the running Scan emits nothing more and reads no record (the owner replaced the
 * table under the scan); its return value is then meaningless and the owner restarts the cursor elsewhere. */
void ZT_NAME(ScanStop)(ZT_T *t);
/* Calls fn once for every entry (both tables while rehashing, spill tables and
 * stashes included), in no particular order. Reads no record. The callback
 * must not change the table. */
void ZT_NAME(ForEach)(ZT_T *t, ZT_SCANFN fn, void *privdata);
/* A random entry, each with about the same probability. */
bool ZT_NAME(FairRandom)(ZT_T *t, ZT_HANDLE *handle);
/* Reallocates the bucket arrays through defragfn (which returns NULL to keep
 * the block). Returns the number of blocks moved. Handles need no update. */
int ZT_NAME(Defrag)(ZT_T *t, void *(*defragfn)(void *));

/* For tests and tuning. The grow fill is FILL_HIGH_PERCENT in zsettab_impl.h. */
size_t ZT_NAME(SpillBuckets)(const ZT_T *t);
size_t ZT_NAME(Spilled)(const ZT_T *t);
size_t ZT_NAME(StashSize)(const ZT_T *t);
bool ZT_NAME(Validate)(ZT_T *t);
