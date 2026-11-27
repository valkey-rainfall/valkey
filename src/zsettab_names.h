/* Names of the width the including file builds (see zsettab.h). Used only by
 * zsettab_impl.h. */
#define ZT_HANDLE uint64_t
#if ZT_W == 5
#define ZT_T zsettab5
#define ZT_TYPE zsettab5Type
#define ZT_SCANFN zsettab5ScanFunction
#define ZT_NAME(x) zsettab5##x
#else
#define ZT_T zsettab8
#define ZT_TYPE zsettab8Type
#define ZT_SCANFN zsettab8ScanFunction
#define ZT_NAME(x) zsettab8##x
#endif
