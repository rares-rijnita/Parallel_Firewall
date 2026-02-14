/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include <stdatomic.h>
#include "packet.h"
#include "ring_buffer.h"

typedef struct to_write {
	int len;
	char out_buffer[256];
	unsigned long timestamp;
} to_write;

typedef struct so_consumer_ctx_t {
	struct so_ring_buffer_t *producer_rb;

	/* TODO: add synchronization primitives for timestamp ordering */
	pthread_t *tids;
	int num_consumers;
	int out_fd;
	pthread_mutex_t ring_mut;
	pthread_mutex_t arr_mut;
	pthread_mutex_t write;

	pthread_cond_t cond;
	pthread_barrier_t bar;
	pthread_barrier_t bar_break;
	pthread_barrier_t bar_fin;
	to_write **arr;
	int arr_pos;

	atomic_int done;
} so_consumer_ctx_t;

int create_consumers(pthread_t *tids, int num_consumers, so_ring_buffer_t *rb,
										 const char *out_filename);

#endif /* __SO_CONSUMER_H__ */
