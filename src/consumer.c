// SPDX-License-Identifier: BSD-3-Clause
#define _GNU_SOURCE

#include <stdio.h>
#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>


#include "consumer.h"
#include "packet.h"
#include "ring_buffer.h"
#include "utils.h"

int compare_timestamp(const void *a, const void *b)
{
	to_write *s1 = *(to_write **)a;
	to_write *s2 = *(to_write **)b;
	unsigned long t1 = s1->timestamp;
	unsigned long t2 = s2->timestamp;

	return t1 - t2;
}

void *consumer_thread(so_consumer_ctx_t *ctx)
{
	struct so_packet_t *pkt;
	char buffer[PKT_SZ], out_buf[PKT_SZ];
	int ok, len;
	int action;
	unsigned long hash, timestamp;

	while (1) {
		pthread_mutex_lock(&(ctx->ring_mut));
		ok = ring_buffer_dequeue(ctx->producer_rb, buffer, PKT_SZ);
		pkt = (struct so_packet_t *)buffer;
		if (ok == 0)
			atomic_store(&(ctx->done), 1);
		pthread_mutex_unlock(&(ctx->ring_mut));
		if (ok == 1) {
			action = process_packet(pkt);
			hash = packet_hash(pkt);
			pthread_mutex_lock(&(ctx->arr_mut));
			timestamp = pkt->hdr.timestamp;
			len = snprintf(out_buf, 256, "%s %016lx %lu\n", RES_TO_STR(action), hash,
										 timestamp);
			ctx->arr[ctx->arr_pos]->timestamp = timestamp;
			ctx->arr[ctx->arr_pos]->len = len;
			memcpy(ctx->arr[ctx->arr_pos]->out_buffer, out_buf, PKT_SZ);
			ctx->arr_pos++;
			pthread_mutex_unlock(&(ctx->arr_mut));
		}

		int ret = pthread_barrier_wait(&(ctx->bar));

		if (ret == PTHREAD_BARRIER_SERIAL_THREAD) {
			pthread_mutex_lock(&(ctx->arr_mut));
			if (ctx->arr_pos >= ctx->num_consumers) {
				ctx->arr_pos = 0;
				qsort(ctx->arr, ctx->num_consumers, sizeof(to_write *), compare_timestamp);
				for (int i = 0; i < ctx->num_consumers; i++)
					write(ctx->out_fd, ctx->arr[i]->out_buffer, ctx->arr[i]->len);
			}
			pthread_mutex_unlock(&(ctx->arr_mut));
		}
		int load = atomic_load(&(ctx->done));

		pthread_barrier_wait(&(ctx->bar_break));
		if (load == 1)
			break;
	}
	int r = pthread_barrier_wait(&(ctx->bar_fin));

	if (r == PTHREAD_BARRIER_SERIAL_THREAD) {
		pthread_mutex_lock(&(ctx->arr_mut));
		qsort(ctx->arr, ctx->arr_pos, sizeof(to_write *), compare_timestamp);
		for (int i = 0; i < ctx->arr_pos; i++)
			write(ctx->out_fd, ctx->arr[i]->out_buffer, ctx->arr[i]->len);
		pthread_mutex_unlock(&(ctx->arr_mut));
	}
	return NULL;
}

int create_consumers(pthread_t *tids, int num_consumers, struct so_ring_buffer_t *rb, const char *out_filename)
{
	so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));

	ctx->arr = malloc(num_consumers * sizeof(to_write *));
	for (int i = 0; i < num_consumers; i++)
		ctx->arr[i] = malloc(sizeof(to_write));

	ctx->arr_pos = 0;

	ctx->tids = tids;
	ctx->num_consumers = num_consumers;
	ctx->producer_rb = rb;
	ctx->out_fd = open(out_filename, O_RDWR | O_CREAT | O_TRUNC, 0666);

	pthread_mutex_init(&(ctx->ring_mut), NULL);
	pthread_mutex_init(&(ctx->arr_mut), NULL);
	pthread_mutex_init(&(ctx->write), NULL);
	pthread_barrier_init(&(ctx->bar), NULL, ctx->num_consumers);
	pthread_barrier_init(&(ctx->bar_break), NULL, ctx->num_consumers);
	pthread_barrier_init(&(ctx->bar_fin), NULL, ctx->num_consumers);

	pthread_cond_init(&(ctx->cond), NULL);

	atomic_init(&(ctx->done), 0);

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		pthread_create(&tids[i], NULL, (void *(*)(void *))consumer_thread, ctx);
	}

	return num_consumers;
}
