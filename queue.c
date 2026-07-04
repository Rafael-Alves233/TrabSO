#include "queue.h"

#include <stdlib.h>

static int indice_fisico(const ReadyQueue *queue, int offset)
{
    /* Converte posicao logica da fila circular para indice do vetor. */
    return (queue->front + offset) % queue->capacity;
}

/*
 * Remove assumindo que o mutex da fila ja esta travado pelo chamador.
 * Os elementos posteriores sao deslocados para preservar a ordem relativa.
 */
static PCB *remove_no_indice_sem_travar(ReadyQueue *queue, int offset)
{
    PCB *removed = queue->items[indice_fisico(queue, offset)];

    for (int i = offset; i < queue->size - 1; i++)
    {
        queue->items[indice_fisico(queue, i)] =
            queue->items[indice_fisico(queue, i + 1)];
    }

    queue->items[indice_fisico(queue, queue->size - 1)] = NULL;
    queue->size--;

    if (queue->size == 0)
    {
        queue->front = 0;
    }

    return removed;
}

int inicializa_fila_prontos(ReadyQueue *queue, int capacity)
{
    if (queue == NULL || capacity <= 0)
    {
        return -1;
    }

    queue->items = calloc((size_t)capacity, sizeof(PCB *));
    if (queue->items == NULL)
    {
        return -1;
    }

    queue->capacity = capacity;
    queue->front = 0;
    queue->size = 0;

    if (pthread_mutex_init(&queue->mutex, NULL) != 0)
    {
        free(queue->items);
        queue->items = NULL;
        return -1;
    }

    return 0;
}

void destroi_fila_prontos(ReadyQueue *queue)
{
    if (queue == NULL)
    {
        return;
    }

    free(queue->items);
    pthread_mutex_destroy(&queue->mutex);
}

int insere_fila_prontos(ReadyQueue *queue, PCB *pcb)
{
    if (queue == NULL || pcb == NULL)
    {
        return -1;
    }

    pthread_mutex_lock(&queue->mutex);

    if (queue->size == queue->capacity)
    {
        pthread_mutex_unlock(&queue->mutex);
        return -1;
    }

    int back = indice_fisico(queue, queue->size);
    queue->items[back] = pcb;
    queue->size++;

    pthread_mutex_unlock(&queue->mutex);
    return 0;
}

PCB *remove_inicio_fila_prontos(ReadyQueue *queue)
{
    if (queue == NULL)
    {
        return NULL;
    }

    pthread_mutex_lock(&queue->mutex);

    if (queue->size == 0)
    {
        pthread_mutex_unlock(&queue->mutex);
        return NULL;
    }

    PCB *removed = queue->items[queue->front];
    queue->items[queue->front] = NULL;
    queue->front = (queue->front + 1) % queue->capacity;
    queue->size--;

    if (queue->size == 0)
    {
        queue->front = 0;
    }

    pthread_mutex_unlock(&queue->mutex);
    return removed;
}

bool fila_prontos_vazia(ReadyQueue *queue)
{
    if (queue == NULL)
    {
        return true;
    }

    pthread_mutex_lock(&queue->mutex);
    bool empty = queue->size == 0;
    pthread_mutex_unlock(&queue->mutex);

    return empty;
}

PCB *remove_maior_prioridade_fila_prontos(ReadyQueue *queue)
{
    if (queue == NULL)
    {
        return NULL;
    }

    pthread_mutex_lock(&queue->mutex);

    if (queue->size == 0)
    {
        pthread_mutex_unlock(&queue->mutex);
        return NULL;
    }

    int best_offset = 0;
    int best_priority = queue->items[queue->front]->priority;

    /*
     * Menor numero representa maior prioridade. Em caso de empate, mantemos
     * o primeiro encontrado para preservar a ordem de chegada.
     */
    for (int i = 1; i < queue->size; i++)
    {
        PCB *candidate = queue->items[indice_fisico(queue, i)];

        if (candidate->priority < best_priority)
        {
            best_priority = candidate->priority;
            best_offset = i;
        }
    }

    PCB *removed = remove_no_indice_sem_travar(queue, best_offset);
    pthread_mutex_unlock(&queue->mutex);

    return removed;
}

bool existe_prioridade_maior_fila_prontos(ReadyQueue *queue, int priority)
{
    if (queue == NULL)
    {
        return false;
    }

    pthread_mutex_lock(&queue->mutex);

    /*
     * Usada pela prioridade preemptiva ao final do quantum: basta saber se
     * existe alguem com prioridade numericamente menor esperando.
     */
    for (int i = 0; i < queue->size; i++)
    {
        PCB *candidate = queue->items[indice_fisico(queue, i)];

        if (candidate->priority < priority)
        {
            pthread_mutex_unlock(&queue->mutex);
            return true;
        }
    }

    pthread_mutex_unlock(&queue->mutex);
    return false;
}

int remove_pcb_fila_prontos(ReadyQueue *queue, PCB *pcb)
{
    if (queue == NULL || pcb == NULL)
    {
        return -1;
    }

    pthread_mutex_lock(&queue->mutex);

    for (int i = 0; i < queue->size; i++)
    {
        if (queue->items[indice_fisico(queue, i)] == pcb)
        {
            remove_no_indice_sem_travar(queue, i);
            pthread_mutex_unlock(&queue->mutex);
            return 0;
        }
    }

    pthread_mutex_unlock(&queue->mutex);
    return -1;
}
