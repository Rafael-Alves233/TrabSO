#include "pcb.h"

#include <stdlib.h>

#include "time_utils.h"

#define PROCESS_WORK_SLICE_MS 5

/*
 * funcao executada por cada thread do processo.
 * a thread fica bloqueada na condition variable do PCB enquanto o processo
 * nao estiver RUNNING. Quando acorda, simula um pequeno trecho de trabalho e
 * desconta o tempo restante protegida pelo mutex do PCB.
 */
static void *executa_thread_processo(void *arg)
{
    TCB *tcb = (TCB *)arg;
    PCB *pcb = tcb->pcb;
    bool should_exit = false;

    while (!should_exit)
    {
        pthread_mutex_lock(&pcb->mutex);

        while (pcb->state != RUNNING && pcb->state != FINISHED)
        {
            pthread_cond_wait(&pcb->cv, &pcb->mutex);
        }

        if (pcb->state == FINISHED)
        {
            pthread_mutex_unlock(&pcb->mutex);
            break;
        }

        if (pcb->remaining_time <= 0)
        {
            pcb->remaining_time = 0;
            pcb->state = FINISHED;
            pthread_cond_broadcast(&pcb->cv);
            pthread_mutex_unlock(&pcb->mutex);
            break;
        }

        /*
         * Cada thread consome no maximo uma fatia pequena por vez. Isso deixa
         * o escalonador observar preempcao/finalizacao com mais frequencia e
         * evita que uma unica thread desconte todo o processo de uma vez.
         */
        int work_ms = pcb->remaining_time;
        if (work_ms > PROCESS_WORK_SLICE_MS)
        {
            work_ms = PROCESS_WORK_SLICE_MS;
        }

        pthread_mutex_unlock(&pcb->mutex);

        sleep_ms(work_ms);

        pthread_mutex_lock(&pcb->mutex);

        if (pcb->state == RUNNING && pcb->remaining_time > 0)
        {
            int actual_work_ms = work_ms;

            /*
             * outra thread do mesmo processo pode ter consumido parte do
             * tempo enquanto esta dormia. Por isso, o desconto precisa ser
             * recalculado dentro da regiao critica.
             */
            if (actual_work_ms > pcb->remaining_time)
            {
                actual_work_ms = pcb->remaining_time;
            }

            pcb->remaining_time -= actual_work_ms;

            if (pcb->remaining_time <= 0)
            {
                pcb->remaining_time = 0;
                pcb->state = FINISHED;
                pthread_cond_broadcast(&pcb->cv);
                should_exit = true;
            }
        }

        if (pcb->state == FINISHED)
        {
            should_exit = true;
        }

        pthread_mutex_unlock(&pcb->mutex);
    }

    return NULL;
}

int inicializa_pcb(PCB *pcb, int pid, int process_len, int priority,
                   int num_threads, int start_time)
{
    if (pcb == NULL || process_len < 0 || priority < 1 || priority > 5 ||
        num_threads <= 0 || start_time < 0)
    {
        return -1;
    }

    pcb->pid = pid;
    pcb->process_len = process_len;
    pcb->remaining_time = process_len;
    pcb->priority = priority;
    pcb->num_threads = num_threads;
    pcb->start_time = start_time;
    pcb->state = READY;
    pcb->thread_ids = NULL;
    pcb->tcbs = NULL;
    pcb->created_threads = 0;
    pcb->running_slots = 0;
    pcb->threads_created = false;
    pcb->threads_joined = false;
    pcb->finish_logged = false;

    if (pthread_mutex_init(&pcb->mutex, NULL) != 0)
    {
        return -1;
    }

    if (pthread_cond_init(&pcb->cv, NULL) != 0)
    {
        pthread_mutex_destroy(&pcb->mutex);
        return -1;
    }

    return 0;
}

void destroi_pcb(PCB *pcb)
{
    if (pcb == NULL)
    {
        return;
    }

    free(pcb->thread_ids);
    free(pcb->tcbs);
    pthread_cond_destroy(&pcb->cv);
    pthread_mutex_destroy(&pcb->mutex);
}

int cria_threads_pcb(PCB *pcb)
{
    if (pcb == NULL)
    {
        return -1;
    }

    if (pcb->threads_created)
    {
        return 0;
    }

    pcb->thread_ids = calloc((size_t)pcb->num_threads, sizeof(pthread_t));
    pcb->tcbs = calloc((size_t)pcb->num_threads, sizeof(TCB));

    if (pcb->thread_ids == NULL || pcb->tcbs == NULL)
    {
        free(pcb->thread_ids);
        free(pcb->tcbs);
        pcb->thread_ids = NULL;
        pcb->tcbs = NULL;
        return -1;
    }

    for (int i = 0; i < pcb->num_threads; i++)
    {
        pcb->tcbs[i].pcb = pcb;
        pcb->tcbs[i].thread_index = i;

        /*
         * cada TCB fica armazenado no proprio PCB, entao o ponteiro recebido
         * pela thread continua valido ate o join e a destruicao do processo.
         */
        if (pthread_create(&pcb->thread_ids[i], NULL, executa_thread_processo,
                           &pcb->tcbs[i]) != 0)
        {
            pthread_mutex_lock(&pcb->mutex);
            pcb->state = FINISHED;
            pthread_cond_broadcast(&pcb->cv);
            pthread_mutex_unlock(&pcb->mutex);

            for (int j = 0; j < i; j++)
            {
                pthread_join(pcb->thread_ids[j], NULL);
            }

            free(pcb->thread_ids);
            free(pcb->tcbs);
            pcb->thread_ids = NULL;
            pcb->tcbs = NULL;
            pcb->created_threads = 0;
            return -1;
        }

        pcb->created_threads++;
    }

    pcb->threads_created = true;
    return 0;
}

void aguarda_threads_pcb(PCB *pcb)
{
    if (pcb == NULL || !pcb->threads_created || pcb->threads_joined)
    {
        return;
    }

    for (int i = 0; i < pcb->created_threads; i++)
    {
        pthread_join(pcb->thread_ids[i], NULL);
    }

    pcb->threads_joined = true;
}
