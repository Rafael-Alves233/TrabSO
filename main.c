#include <stdio.h>
#include <stdlib.h>

#include "log.h"
#include "pcb.h"
#include "scheduler.h"
#include "time_utils.h"

#ifndef CPU_COUNT
#define CPU_COUNT 1
#endif

#define LOG_FILE_NAME "log_execucao_minikernel.txt"

static void destroi_processos(PCB *processes, int count)
{
    if (processes == NULL) {
        return;
    }

    for (int i = 0; i < count; i++) {
        aguarda_threads_pcb(&processes[i]);
        destroi_pcb(&processes[i]);
    }

    free(processes);
}

static int le_arquivo_entrada(const char *path, PCB **processes_out,
                           int *process_count_out,
                           SchedulingPolicy *policy_out, LogBuffer *log)
{
    FILE *input = fopen(path, "r");
    if (input == NULL) {
        adiciona_log(log, "[ERRO] Nao foi possivel abrir arquivo de entrada\n");
        return -1;
    }

    int process_count = 0;
    if (fscanf(input, "%d", &process_count) != 1 || process_count <= 0) {
        fclose(input);
        adiciona_log(log, "[ERRO] Quantidade de processos invalida\n");
        return -1;
    }

    PCB *processes = calloc((size_t)process_count, sizeof(PCB));
    if (processes == NULL) {
        fclose(input);
        adiciona_log(log, "[ERRO] Falha de memoria ao criar PCBs\n");
        return -1;
    }

    int initialized = 0;

    for (int i = 0; i < process_count; i++) {
        int process_len = 0;
        int priority = 0;
        int num_threads = 0;
        int start_time = 0;

        if (fscanf(input, "%d", &process_len) != 1 ||
            fscanf(input, "%d", &priority) != 1 ||
            fscanf(input, "%d", &num_threads) != 1 ||
            fscanf(input, "%d", &start_time) != 1) {
            fclose(input);
            destroi_processos(processes, initialized);
            adiciona_log(log, "[ERRO] Entrada incompleta para processo %d\n",
                       i + 1);
            return -1;
        }

        if (inicializa_pcb(&processes[i], i + 1, process_len, priority, num_threads,
                     start_time) != 0) {
            fclose(input);
            destroi_processos(processes, initialized);
            adiciona_log(log, "[ERRO] Dados invalidos para processo %d\n",
                       i + 1);
            return -1;
        }

        initialized++;
    }

    int policy_value = 0;
    if (fscanf(input, "%d", &policy_value) != 1 ||
        policy_value < POLICY_FCFS ||
        policy_value > POLICY_PRIORITY_PREEMPTIVE) {
        fclose(input);
        destroi_processos(processes, initialized);
        adiciona_log(log, "[ERRO] Politica de escalonamento invalida\n");
        return -1;
    }

    fclose(input);

    *processes_out = processes;
    *process_count_out = process_count;
    *policy_out = (SchedulingPolicy)policy_value;
    return 0;
}

static int executa_kernel(PCB *processes, int process_count,
                      SchedulingPolicy policy, LogBuffer *log)
{
    SimulationClock clock;
    SchedulerContext context;
    pthread_t generator_thread;
    pthread_t scheduler_thread;
    GeneratorArgs generator_args;
    SchedulerArgs scheduler_args;

    /*
     * Guard rail temporario desta etapa: impede que uma politica ainda nao
     * implementada crie threads que ficariam bloqueadas.
     */
    if ((policy != POLICY_FCFS &&
         policy != POLICY_ROUND_ROBIN &&
         policy != POLICY_PRIORITY_PREEMPTIVE) ||
        CPU_COUNT != 1) {
        adiciona_log(log,
                   "[ERRO] Esta etapa implementa apenas FCFS/RR/PRIORITY "
                   "monoprocessador\n");
        return -1;
    }

    inicia_relogio(&clock);

    if (inicializa_escalonador_contexto(&context, processes, process_count, policy,
                               CPU_COUNT, log, &clock) != 0) {
        adiciona_log(log, "[ERRO] Falha ao inicializar escalonador\n");
        return -1;
    }

    generator_args.context = &context;
    scheduler_args.context = &context;
    scheduler_args.cpu_id = 1;

    if (pthread_create(&scheduler_thread, NULL, executa_escalonador,
                       &scheduler_args) != 0) {
        destroi_escalonador_contexto(&context);
        adiciona_log(log, "[ERRO] Falha ao criar thread escalonadora\n");
        return -1;
    }

    if (pthread_create(&generator_thread, NULL, executa_gerador_processos,
                       &generator_args) != 0) {
        marca_gerador_finalizado(&context);
        pthread_join(scheduler_thread, NULL);
        destroi_escalonador_contexto(&context);
        adiciona_log(log, "[ERRO] Falha ao criar thread geradora\n");
        return -1;
    }

    pthread_join(generator_thread, NULL);
    pthread_join(scheduler_thread, NULL);
    destroi_escalonador_contexto(&context);

    return 0;
}

int main(int argc, char *argv[])
{
    LogBuffer log;

    /*
     * O programa nao imprime no terminal. Ate erros de uso sao registrados
     * no arquivo de log ao final da execucao.
     */
    if (inicializa_log(&log) != 0) {
        return 1;
    }

    PCB *processes = NULL;
    int process_count = 0;
    SchedulingPolicy policy = POLICY_FCFS;
    int exit_code = 0;

    if (argc != 2) {
        adiciona_log(&log, "[ERRO] Uso esperado: ./trabSO entrada.txt\n");
        exit_code = 1;
    } else if (le_arquivo_entrada(argv[1], &processes, &process_count, &policy,
                               &log) != 0) {
        exit_code = 1;
    } else if (executa_kernel(processes, process_count, policy, &log) != 0) {
        exit_code = 1;
    }

    destroi_processos(processes, process_count);

    if (salva_log_em_arquivo(&log, LOG_FILE_NAME) != 0) {
        exit_code = 1;
    }

    destroi_log(&log);

    return exit_code;
}
