// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"

// link-uri catre documentatie
// https://www.youtube.com/watch?v=oyX30WVuEos
// https://mobylab.docs.crescdi.pub.ro/docs/parallelAndDistributed/laboratory5/sinchronizationProblems/producerConsumer/
// am ales o implementare cu semafor datorita simplitatii implementarii si
// datorita faptului ca nu exista riscuri de suprasirere

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->cap = cap;
	ring->data = calloc(cap, sizeof(char));
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
	ring->ok = 0;
	pthread_mutex_init(&(ring->mutex), NULL);
	sem_init(&(ring->empty), 0, cap / PKT_SZ);
	sem_init(&(ring->full), 0, 0);
	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */

	sem_wait(&(ring->empty));
	pthread_mutex_lock(&(ring->mutex));

	ring->len += size;
	size_t i;

	for (i = 0; i < size; i++) {
		ring->data[ring->write_pos++] = *((char *)data + i);
		if (ring->write_pos >= ring->cap)
			ring->write_pos = 0;
	}

	pthread_mutex_unlock(&(ring->mutex));
	sem_post(&(ring->full));

	return 1;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */

	sem_wait(&(ring->full));
	pthread_mutex_lock(&ring->mutex);

	if ((ring->len == 0) && (ring->ok == true)) {
		pthread_mutex_unlock(&ring->mutex);
		return 0;
	}

	ring->len -= size;
	size_t i;

	for (i = 0; i < size; i++) {
		*((char *)data + i) = ring->data[ring->read_pos++];
		if (ring->read_pos >= ring->cap)
			ring->read_pos = 0;
	}

	pthread_mutex_unlock(&(ring->mutex));
	sem_post(&(ring->empty));

	return 1;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	free(ring->data);
	pthread_mutex_destroy(&(ring->mutex));
	sem_destroy(&(ring->full));
	sem_destroy(&(ring->empty));
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	ring->ok = true;
	int i;

	// numarul maxim de thread-uri posibile este 32, if in firewall.c
	for (i = 0; i < 32; i++)
		sem_post(&(ring->full));
}
