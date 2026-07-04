#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <stdbool.h>
#include <pthread.h>

#include "log.h"
#include "pcb.h"
#include "queue.h"
#include "time_utils.h"

#define ROUND_ROBIN_QUANTUM_MS 500

typedef enum {
    POLICY_FCFS = 1,
    POLICY_ROUND_ROBIN = 2,
    POLICY_PRIORITY_PREEMPTIVE = 3
} SchedulingPolicy;

typedef struct {
    PCB *processes;
    int process_count;
    SchedulingPolicy policy;
    int cpu_count;
    ReadyQueue ready_queue;
    LogBuffer *log;
    SimulationClock *clock;

    /*
     * Mutex/CV globais do escalonador. Protegem generator_done,
     * running_processes e a coordenacao entre gerador e escalonador.
     */
    pthread_mutex_t mutex;
    pthread_cond_t cv;
    bool generator_done;
    int running_processes;
    /* Impede que duas threads escalonadoras escrevam o log final duplicado. */
    bool log_final_registrado;
} SchedulerContext;

typedef struct {
    SchedulerContext *context;
} GeneratorArgs;

typedef struct {
    SchedulerContext *context;
    int cpu_id;
} SchedulerArgs;

int inicializa_escalonador_contexto(SchedulerContext *context, PCB *processes,
                           int process_count, SchedulingPolicy policy,
                           int cpu_count, LogBuffer *log,
                           SimulationClock *clock);
void destroi_escalonador_contexto(SchedulerContext *context);
void marca_gerador_finalizado(SchedulerContext *context);
void *executa_gerador_processos(void *arg);
void *executa_escalonador(void *arg);

#endif
