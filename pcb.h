#ifndef PCB_H
#define PCB_H

#include <stdbool.h>
#include <pthread.h>

typedef enum {
    READY,
    RUNNING,
    FINISHED
} ProcessState;

typedef struct PCB PCB;

typedef struct TCB {
    PCB *pcb;
    int thread_index;
} TCB;

struct PCB {
    /* Campos descritos no enunciado do trabalho. */
    int pid;
    int process_len;
    int remaining_time;
    int priority;
    int num_threads;
    int start_time;
    ProcessState state;
    pthread_mutex_t mutex;
    pthread_cond_t cv;
    pthread_t *thread_ids;

    /* Campos auxiliares para controlar ciclo de vida das pthreads. */
    TCB *tcbs;
    int created_threads;

    /*
     * Quantos processadores logicos estao executando este processo agora.
     * No multiprocessador, um mesmo PID pode ocupar mais de uma CPU quando
     * possui multiplas threads.
     */
    int running_slots;
    bool threads_created;
    bool threads_joined;

    /*
     * Evita que duas CPUs registrem a finalizacao do mesmo processo no log.
     */
    bool finish_logged;
};

int inicializa_pcb(PCB *pcb, int pid, int process_len, int priority,
             int num_threads, int start_time);
void destroi_pcb(PCB *pcb);
int cria_threads_pcb(PCB *pcb);
void aguarda_threads_pcb(PCB *pcb);

#endif
