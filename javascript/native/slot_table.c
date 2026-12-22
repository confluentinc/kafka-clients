// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The slot table of a client (util.h): the native objects JS holds by number,
// so no JS object, and no finalizer, is made per object. The producer keeps
// the send contexts whose record future JS may wait on, and the admin client
// its futures. The free slots are chained through `free_next`, lowest number
// first, and the table doubles when none is free. It runs on the JS thread
// only, so it takes no lock.

#include <stdlib.h>

#include "util.h"

void slot_table_init(SlotTable* t, int32_t first) {
    t->items = NULL;
    t->free_next = NULL;
    t->count = 0;
    t->free_head = -1;
    t->first = first;
}

int32_t slot_table_take(SlotTable* t, void* item) {
    if (t->free_head < 0) {
        int32_t grown = t->count == 0 ? t->first : t->count * 2;
        if (grown <= t->count) return -1;
        void** items = (void**)realloc(t->items, (size_t)grown * sizeof(void*));
        if (items == NULL) return -1;
        t->items = items;
        int32_t* next = (int32_t*)realloc(t->free_next, (size_t)grown * sizeof(int32_t));
        if (next == NULL) return -1;
        t->free_next = next;
        for (int32_t i = grown - 1; i >= t->count; i--) {
            t->items[i] = NULL;
            t->free_next[i] = t->free_head;
            t->free_head = i;
        }
        t->count = grown;
    }
    int32_t i = t->free_head;
    t->free_head = t->free_next[i];
    t->items[i] = item;
    return i;
}

void slot_table_give_back(SlotTable* t, int32_t i) {
    t->items[i] = NULL;
    t->free_next[i] = t->free_head;
    t->free_head = i;
}

void* slot_table_get(const SlotTable* t, int32_t i) {
    return i >= 0 && i < t->count ? t->items[i] : NULL;
}

void slot_table_free(SlotTable* t) {
    free(t->items);
    free(t->free_next);
    t->items = NULL;
    t->free_next = NULL;
    t->count = 0;
    t->free_head = -1;
}
