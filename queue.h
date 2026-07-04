#ifndef QUEUE_H
#define QUEUE_H

#include <stdbool.h>
#include <pthread.h>

#include "pcb.h"

typedef struct
{
    /* Fila circular de PCBs prontos; todas as operacoes publicas sao thread-safe. */
    PCB **items;
    int capacity;
    int front;
    int size;
    pthread_mutex_t mutex;
} ReadyQueue;

int inicializa_fila_prontos(ReadyQueue *queue, int capacity);
void destroi_fila_prontos(ReadyQueue *queue);
int insere_fila_prontos(ReadyQueue *queue, PCB *pcb);
PCB *remove_inicio_fila_prontos(ReadyQueue *queue);
bool fila_prontos_vazia(ReadyQueue *queue);
PCB *remove_maior_prioridade_fila_prontos(ReadyQueue *queue);
bool existe_prioridade_maior_fila_prontos(ReadyQueue *queue, int priority);
int remove_pcb_fila_prontos(ReadyQueue *queue, PCB *pcb);

#endif
