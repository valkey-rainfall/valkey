/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* State shared by both widths of the compact zset table (zsettab5.c, zsettab8.c);
 * the table code itself is zsettab_impl.h. */
#include "zsettab.h"

void (*zsettabAsyncFreeHook)(void (*job)(void **args), void *arg) = NULL;
void (*zsettabRehashStateHook)(void *table, int width, int starting) = NULL;
int zsettabResizePolicy = ZSETTAB_RESIZE_ALLOW;
