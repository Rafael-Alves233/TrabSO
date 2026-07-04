#include "scheduler.h"

#include <stdlib.h>

#define SCHEDULER_POLL_INTERVAL_MS 5

static void finaliza_processo_apos_falha_enfileirar(PCB *pcb)
{
    pthread_mutex_lock(&pcb->mutex);
    pcb->state = FINISHED;
    pthread_cond_broadcast(&pcb->cv);
    pthread_mutex_unlock(&pcb->mutex);
}

int inicializa_escalonador_contexto(SchedulerContext *context, PCB *processes,
                           int process_count, SchedulingPolicy policy,
                           int cpu_count, LogBuffer *log,
                           SimulationClock *clock)
{
    if (context == NULL || processes == NULL || process_count <= 0 ||
        cpu_count <= 0 || log == NULL || clock == NULL) {
        return -1;
    }

    context->processes = processes;
    context->process_count = process_count;
    context->policy = policy;
    context->cpu_count = cpu_count;
    context->log = log;
    context->clock = clock;
    context->generator_done = false;
    context->running_processes = 0;

    if (inicializa_fila_prontos(&context->ready_queue, process_count) != 0) {
        return -1;
    }

    if (pthread_mutex_init(&context->mutex, NULL) != 0) {
        destroi_fila_prontos(&context->ready_queue);
        return -1;
    }

    if (pthread_cond_init(&context->cv, NULL) != 0) {
        pthread_mutex_destroy(&context->mutex);
        destroi_fila_prontos(&context->ready_queue);
        return -1;
    }

    return 0;
}

void destroi_escalonador_contexto(SchedulerContext *context)
{
    if (context == NULL) {
        return;
    }

    pthread_cond_destroy(&context->cv);
    pthread_mutex_destroy(&context->mutex);
    destroi_fila_prontos(&context->ready_queue);
}

void marca_gerador_finalizado(SchedulerContext *context)
{
    pthread_mutex_lock(&context->mutex);
    context->generator_done = true;
    pthread_cond_broadcast(&context->cv);
    pthread_mutex_unlock(&context->mutex);
}

static int enfileira_processo_chegado(SchedulerContext *context, PCB *pcb)
{
    /*
     * As threads do processo sao criadas no momento em que ele chega.
     * Elas entram bloqueadas no PCB ate que o escalonador mude o estado
     * para RUNNING e faca o broadcast.
     */
    if (cria_threads_pcb(pcb) != 0) {
        adiciona_log(context->log,
                   "[ERRO] Falha ao criar threads do processo PID %d\n",
                   pcb->pid);
        return -1;
    }

    pthread_mutex_lock(&context->mutex);

    if (insere_fila_prontos(&context->ready_queue, pcb) != 0) {
        pthread_mutex_unlock(&context->mutex);
        finaliza_processo_apos_falha_enfileirar(pcb);
        adiciona_log(context->log,
                   "[ERRO] Falha ao inserir processo PID %d na fila\n",
                   pcb->pid);
        return -1;
    }

    pthread_cond_broadcast(&context->cv);
    pthread_mutex_unlock(&context->mutex);

    return 0;
}

void *executa_gerador_processos(void *arg)
{
    GeneratorArgs *generator_args = (GeneratorArgs *)arg;
    SchedulerContext *context = generator_args->context;
    bool *created = calloc((size_t)context->process_count, sizeof(bool));

    if (created == NULL) {
        adiciona_log(context->log, "[ERRO] Falha de memoria no gerador\n");
        marca_gerador_finalizado(context);
        return NULL;
    }

    int created_count = 0;

    while (created_count < context->process_count) {
        long now = relogio_agora_ms(context->clock);
        bool created_any = false;
        int next_start = -1;

        for (int i = 0; i < context->process_count; i++) {
            PCB *pcb = &context->processes[i];

            if (!created[i] && pcb->start_time <= now) {
                if (enfileira_processo_chegado(context, pcb) != 0) {
                    free(created);
                    marca_gerador_finalizado(context);
                    return NULL;
                }

                created[i] = true;
                created_count++;
                created_any = true;
            } else if (!created[i] &&
                       (next_start < 0 || pcb->start_time < next_start)) {
                next_start = pcb->start_time;
            }
        }

        if (!created_any && created_count < context->process_count) {
            long wait_ms = (long)next_start - now;

            /*
             * O gerador dorme em passos curtos para respeitar tempos de
             * chegada sem ficar em espera ocupada.
             */
            if (wait_ms < 1) {
                wait_ms = 1;
            } else if (wait_ms > 10) {
                wait_ms = 10;
            }

            sleep_ms((int)wait_ms);
        }
    }

    free(created);
    marca_gerador_finalizado(context);
    return NULL;
}

static PCB *aguarda_proximo_processo(SchedulerContext *context)
{
    pthread_mutex_lock(&context->mutex);

    /*
     * Enquanto nao houver processo pronto e o gerador ainda puder criar novos
     * processos, o escalonador dorme na condition variable global.
     */
    while (fila_prontos_vazia(&context->ready_queue) &&
           !context->generator_done) {
        pthread_cond_wait(&context->cv, &context->mutex);
    }

    if (fila_prontos_vazia(&context->ready_queue) &&
        context->generator_done && context->running_processes == 0) {
        pthread_mutex_unlock(&context->mutex);
        return NULL;
    }

    PCB *pcb = NULL;

    if (context->policy == POLICY_PRIORITY_PREEMPTIVE) {
        pcb = remove_maior_prioridade_fila_prontos(&context->ready_queue);
    } else {
        pcb = remove_inicio_fila_prontos(&context->ready_queue);
    }

    if (pcb != NULL) {
        context->running_processes++;
    }

    pthread_mutex_unlock(&context->mutex);
    return pcb;
}

static void finaliza_execucao_processo(SchedulerContext *context)
{
    pthread_mutex_lock(&context->mutex);
    context->running_processes--;
    pthread_cond_broadcast(&context->cv);
    pthread_mutex_unlock(&context->mutex);
}

static int reenfileira_processo_pronto(SchedulerContext *context, PCB *pcb)
{
    pthread_mutex_lock(&context->mutex);

    int result = insere_fila_prontos(&context->ready_queue, pcb);
    context->running_processes--;
    pthread_cond_broadcast(&context->cv);

    pthread_mutex_unlock(&context->mutex);

    return result;
}

static void executa_processo_fcfs(SchedulerContext *context, PCB *pcb)
{
    pthread_mutex_lock(&pcb->mutex);

    if (pcb->state != FINISHED) {
        /* FCFS nao preempta: o processo fica RUNNING ate terminar. */
        pcb->state = RUNNING;
        adiciona_log(context->log, "[FCFS] Executando processo PID %d\n",
                   pcb->pid);
        pthread_cond_broadcast(&pcb->cv);
    }

    while (pcb->state != FINISHED) {
        pthread_cond_wait(&pcb->cv, &pcb->mutex);
    }

    pthread_mutex_unlock(&pcb->mutex);

    adiciona_log(context->log, "[FCFS] Processo PID %d finalizado\n", pcb->pid);
    finaliza_execucao_processo(context);
}

static bool aguarda_quantum_processo(SchedulerContext *context, PCB *pcb,
                                     int start_remaining)
{
    long quantum_start = relogio_agora_ms(context->clock);
    int target_work = start_remaining;
    bool finished = false;

    if (target_work > ROUND_ROBIN_QUANTUM_MS) {
        target_work = ROUND_ROBIN_QUANTUM_MS;
    }

    while (true) {
        int remaining = 0;

        sleep_ms(SCHEDULER_POLL_INTERVAL_MS);

        pthread_mutex_lock(&pcb->mutex);

        remaining = pcb->remaining_time;
        if (pcb->state == FINISHED || remaining <= 0) {
            pcb->remaining_time = 0;
            pcb->state = FINISHED;
            pthread_cond_broadcast(&pcb->cv);
            finished = true;
        }

        pthread_mutex_unlock(&pcb->mutex);

        int consumed = start_remaining - remaining;
        long elapsed = relogio_agora_ms(context->clock) - quantum_start;

        /*
         * O processo deve ocupar a CPU pelo quantum inteiro. A segunda parte
         * da condicao evita que atrasos do SO facam um processo ser
         * preemptado antes de consumir o quantum simulado.
         */
        if (elapsed >= ROUND_ROBIN_QUANTUM_MS &&
            (finished || consumed >= target_work)) {
            break;
        }
    }

    return finished;
}

static void executa_processo_round_robin(SchedulerContext *context, PCB *pcb)
{
    int start_remaining = 0;

    pthread_mutex_lock(&pcb->mutex);

    if (pcb->state != FINISHED) {
        pcb->state = RUNNING;
        start_remaining = pcb->remaining_time;
        adiciona_log(context->log,
                   "[RR] Executando processo PID %d com quantum %dms\n",
                   pcb->pid, ROUND_ROBIN_QUANTUM_MS);
        pthread_cond_broadcast(&pcb->cv);
    }

    pthread_mutex_unlock(&pcb->mutex);

    if (start_remaining <= 0) {
        adiciona_log(context->log, "[RR] Processo PID %d finalizado\n",
                   pcb->pid);
        finaliza_execucao_processo(context);
        return;
    }

    bool finished =
        aguarda_quantum_processo(context, pcb, start_remaining);

    pthread_mutex_lock(&pcb->mutex);

    if (pcb->state == FINISHED || pcb->remaining_time <= 0) {
        pcb->remaining_time = 0;
        pcb->state = FINISHED;
        pthread_cond_broadcast(&pcb->cv);
        finished = true;
    } else {
        /*
         * Ao fim do quantum, o processo ainda incompleto volta para READY
         * e sera reinserido no final da fila circular.
         */
        pcb->state = READY;
        pthread_cond_broadcast(&pcb->cv);
    }

    pthread_mutex_unlock(&pcb->mutex);

    if (finished) {
        adiciona_log(context->log, "[RR] Processo PID %d finalizado\n",
                   pcb->pid);
        finaliza_execucao_processo(context);
        return;
    }

    if (reenfileira_processo_pronto(context, pcb) != 0) {
        finaliza_processo_apos_falha_enfileirar(pcb);
        adiciona_log(context->log,
                   "[ERRO] Falha ao reinserir processo PID %d na fila\n",
                   pcb->pid);
    }
}

static void executa_processo_prioridade(SchedulerContext *context, PCB *pcb)
{
    bool logou_execucao = false;

    while (true) {
        int start_remaining = 0;
        bool finished = false;

        pthread_mutex_lock(&pcb->mutex);

        if (pcb->state != FINISHED) {
            pcb->state = RUNNING;
            start_remaining = pcb->remaining_time;

            if (!logou_execucao) {
                adiciona_log(context->log,
                             "[PRIORITY] Executando processo PID %d "
                             "prioridade %d \n",
                             pcb->pid, pcb->priority);
                logou_execucao = true;
            }

            pthread_cond_broadcast(&pcb->cv);
        }

        pthread_mutex_unlock(&pcb->mutex);

        if (start_remaining <= 0) {
            finished = true;
        } else {
            finished = aguarda_quantum_processo(context, pcb, start_remaining);
        }

        pthread_mutex_lock(&pcb->mutex);

        if (pcb->state == FINISHED || pcb->remaining_time <= 0 || finished) {
            pcb->remaining_time = 0;
            pcb->state = FINISHED;
            pthread_cond_broadcast(&pcb->cv);
            pthread_mutex_unlock(&pcb->mutex);

            adiciona_log(context->log,
                         "[PRIORITY] Processo PID %d finalizado\n",
                         pcb->pid);
            finaliza_execucao_processo(context);
            return;
        }

        /*
         * A preempcao por prioridade so acontece ao final do quantum.
         * Se chegou processo com prioridade numericamente menor, o atual
         * volta para READY e retorna ao fim da fila.
         */
        if (existe_prioridade_maior_fila_prontos(&context->ready_queue,
                                                 pcb->priority)) {
            pcb->state = READY;
            pthread_cond_broadcast(&pcb->cv);
            pthread_mutex_unlock(&pcb->mutex);

            if (reenfileira_processo_pronto(context, pcb) != 0) {
                finaliza_processo_apos_falha_enfileirar(pcb);
                adiciona_log(context->log,
                             "[ERRO] Falha ao reinserir processo PID %d "
                             "na fila\n",
                             pcb->pid);
            }

            return;
        }

        pthread_mutex_unlock(&pcb->mutex);
    }
}

void *executa_escalonador(void *arg)
{
    SchedulerArgs *scheduler_args = (SchedulerArgs *)arg;
    SchedulerContext *context = scheduler_args->context;

    if ((context->policy != POLICY_FCFS &&
         context->policy != POLICY_ROUND_ROBIN &&
         context->policy != POLICY_PRIORITY_PREEMPTIVE) ||
        context->cpu_count != 1) {
        adiciona_log(context->log,
                   "[ERRO] Esta etapa implementa apenas FCFS/RR/PRIORITY "
                   "monoprocessador\n");
        marca_gerador_finalizado(context);
        return NULL;
    }

    (void)scheduler_args->cpu_id;

    while (true) {
        PCB *next = aguarda_proximo_processo(context);

        if (next == NULL) {
            break;
        }

        if (context->policy == POLICY_FCFS) {
            executa_processo_fcfs(context, next);
        } else if (context->policy == POLICY_ROUND_ROBIN) {
            executa_processo_round_robin(context, next);
        } else {
            executa_processo_prioridade(context, next);
        }
    }

    adiciona_log(context->log,
               "Escalonador terminou execução de todos processos\n");

    return NULL;
}
