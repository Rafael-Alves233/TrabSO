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
#define MAX_CPU_COUNT 2

/*
 * Libera a lista de PCBs criada na leitura da entrada. Antes de destruir cada
 * PCB, faz join nas threads que chegaram a ser criadas para evitar recursos
 * pendentes e acessos a memoria ja liberada.
 */
static void destroi_processos(PCB *processes, int count)
{
    if (processes == NULL)
    {
        return;
    }

    for (int i = 0; i < count; i++)
    {
        aguarda_threads_pcb(&processes[i]);
        destroi_pcb(&processes[i]);
    }

    free(processes);
}

/*
 * Le o arquivo no formato definido pelo enunciado, cria os PCBs com PID logico
 * sequencial e converte a ultima linha para a politica de escalonamento usada
 * pelo restante da simulacao.
 */
static int le_arquivo_entrada(const char *path, PCB **processes_out,
                              int *process_count_out,
                              SchedulingPolicy *policy_out, LogBuffer *log)
{
    FILE *input = fopen(path, "r");
    if (input == NULL)
    {
        adiciona_log(log, "[ERRO] Nao foi possivel abrir arquivo de entrada\n");
        return -1;
    }

    int process_count = 0;
    if (fscanf(input, "%d", &process_count) != 1 || process_count <= 0)
    {
        fclose(input);
        adiciona_log(log, "[ERRO] Quantidade de processos invalida\n");
        return -1;
    }

    PCB *processes = calloc((size_t)process_count, sizeof(PCB));
    if (processes == NULL)
    {
        fclose(input);
        adiciona_log(log, "[ERRO] Falha de memoria ao criar PCBs\n");
        return -1;
    }

    int initialized = 0;

    for (int i = 0; i < process_count; i++)
    {
        int process_len = 0;
        int priority = 0;
        int num_threads = 0;
        int start_time = 0;

        if (fscanf(input, "%d", &process_len) != 1 ||
            fscanf(input, "%d", &priority) != 1 ||
            fscanf(input, "%d", &num_threads) != 1 ||
            fscanf(input, "%d", &start_time) != 1)
        {
            fclose(input);
            destroi_processos(processes, initialized);
            adiciona_log(log, "[ERRO] Entrada incompleta para processo %d\n",
                         i + 1);
            return -1;
        }

        if (inicializa_pcb(&processes[i], i + 1, process_len, priority, num_threads,
                           start_time) != 0)
        {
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
        policy_value > POLICY_PRIORITY_PREEMPTIVE)
    {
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

/*
 * Orquestra uma execucao completa do mini-kernel: inicializa relogio e contexto,
 * cria a thread geradora e as threads escalonadoras, espera todo mundo terminar
 * e libera os recursos compartilhados do escalonador.
 */
static int executa_kernel(PCB *processes, int process_count,
                          SchedulingPolicy policy, LogBuffer *log)
{
    SimulationClock clock;
    SchedulerContext context;
    pthread_t generator_thread;
    pthread_t scheduler_threads[MAX_CPU_COUNT];
    GeneratorArgs generator_args;
    SchedulerArgs scheduler_args[MAX_CPU_COUNT];
    /* Usado para dar join apenas nas threads que foram criadas com sucesso. */
    int schedulers_created = 0;

    /*
     * O trabalho exige um alvo monoprocessador e outro multiprocessador com
     * dois processadores logicos. Outros valores de CPU_COUNT sao rejeitados.
     */
    if ((policy != POLICY_FCFS &&
         policy != POLICY_ROUND_ROBIN &&
         policy != POLICY_PRIORITY_PREEMPTIVE) ||
        CPU_COUNT < 1 ||
        CPU_COUNT > MAX_CPU_COUNT)
    {
        adiciona_log(log,
                     "[ERRO] Quantidade de processadores invalida\n");
        return -1;
    }

    inicia_relogio(&clock);

    if (inicializa_escalonador_contexto(&context, processes, process_count, policy,
                                        CPU_COUNT, log, &clock) != 0)
    {
        adiciona_log(log, "[ERRO] Falha ao inicializar escalonador\n");
        return -1;
    }

    generator_args.context = &context;

    /*
     * Cada thread escalonadora representa um processador logico. No alvo
     * monoprocessador este laco cria uma thread; no multiprocessador, duas.
     */
    for (int i = 0; i < CPU_COUNT; i++)
    {
        scheduler_args[i].context = &context;
        scheduler_args[i].cpu_id = i;

        if (pthread_create(&scheduler_threads[i], NULL, executa_escalonador,
                           &scheduler_args[i]) != 0)
        {
            /*
             * Se uma criacao falhar no meio do caminho, avisamos os
             * escalonadores ja criados para que saiam da espera.
             */
            marca_gerador_finalizado(&context);

            for (int j = 0; j < schedulers_created; j++)
            {
                pthread_join(scheduler_threads[j], NULL);
            }

            destroi_escalonador_contexto(&context);
            adiciona_log(log, "[ERRO] Falha ao criar thread escalonadora\n");
            return -1;
        }

        schedulers_created++;
    }

    /*
     * O gerador pode iniciar depois dos escalonadores porque eles ficam
     * bloqueados na condition variable ate algum processo chegar.
     */
    if (pthread_create(&generator_thread, NULL, executa_gerador_processos,
                       &generator_args) != 0)
    {
        marca_gerador_finalizado(&context);

        for (int i = 0; i < schedulers_created; i++)
        {
            pthread_join(scheduler_threads[i], NULL);
        }

        destroi_escalonador_contexto(&context);
        adiciona_log(log, "[ERRO] Falha ao criar thread geradora\n");
        return -1;
    }

    /*
     * Primeiro esperamos o gerador terminar de criar todos os processos.
     * Depois esperamos os escalonadores consumirem tudo que ainda restou.
     */
    pthread_join(generator_thread, NULL);

    for (int i = 0; i < schedulers_created; i++)
    {
        pthread_join(scheduler_threads[i], NULL);
    }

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
    if (inicializa_log(&log) != 0)
    {
        return 1;
    }

    PCB *processes = NULL;
    int process_count = 0;
    SchedulingPolicy policy = POLICY_FCFS;
    int exit_code = 0;

    if (argc != 2)
    {
        adiciona_log(&log, "[ERRO] Uso esperado: ./trabSO entrada.txt\n");
        exit_code = 1;
    }
    else if (le_arquivo_entrada(argv[1], &processes, &process_count, &policy,
                                &log) != 0)
    {
        exit_code = 1;
    }
    else if (executa_kernel(processes, process_count, policy, &log) != 0)
    {
        exit_code = 1;
    }

    destroi_processos(processes, process_count);

    if (salva_log_em_arquivo(&log, LOG_FILE_NAME) != 0)
    {
        exit_code = 1;
    }

    destroi_log(&log);

    return exit_code;
}
