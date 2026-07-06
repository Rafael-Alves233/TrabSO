#include "scheduler.h"

#include <stdlib.h>

#define SCHEDULER_POLL_INTERVAL_MS 5

/*
 * Usada em caminhos de erro: acorda as threads do processo e impede que elas
 * fiquem bloqueadas para sempre esperando serem escalonadas.
 */
static void finaliza_processo_apos_falha_enfileirar(PCB *pcb)
{
    pthread_mutex_lock(&pcb->mutex);
    pcb->state = FINISHED;
    pthread_cond_broadcast(&pcb->cv);
    pthread_mutex_unlock(&pcb->mutex);
}

/*
 * Inicializa o contexto compartilhado pelos escalonadores e pelo gerador. Esse
 * contexto concentra a fila de prontos, a condition variable global e os
 * contadores usados para decidir quando a simulacao pode terminar.
 */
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
    context->log_final_registrado = false;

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

/*
 * Destroi os sincronizadores e a fila pertencentes ao contexto do escalonador.
 * Neste ponto, a main ja fez join no gerador e nas threads escalonadoras.
 */
void destroi_escalonador_contexto(SchedulerContext *context)
{
    if (context == NULL) {
        return;
    }

    pthread_cond_destroy(&context->cv);
    pthread_mutex_destroy(&context->mutex);
    destroi_fila_prontos(&context->ready_queue);
}

/*
 * Marca que nao havera novas chegadas de processos. O broadcast e necessario
 * para acordar escalonadores que estejam dormindo aguardando trabalho.
 */
void marca_gerador_finalizado(SchedulerContext *context)
{
    /*
     * O broadcast acorda escalonadores que estejam esperando chegada de
     * processo. Eles reavaliam a condicao de parada protegidos pelo mutex.
     */
    pthread_mutex_lock(&context->mutex);
    context->generator_done = true;
    pthread_cond_broadcast(&context->cv);
    pthread_mutex_unlock(&context->mutex);
}

/*
 * Materializa a chegada de um processo: cria suas threads, coloca o PCB na fila
 * de prontos e acorda os escalonadores para que a nova opcao seja considerada.
 */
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

    /*
     * A insercao e o broadcast ficam juntos para que um escalonador acordado
     * ja enxergue o processo na fila compartilhada.
     */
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

/*
 * Calcula quantas CPUs podem executar o mesmo processo ao mesmo tempo. O limite
 * respeita tanto a quantidade de processadores logicos quanto a quantidade de
 * threads do processo.
 */
static int limite_execucoes_simultaneas(const SchedulerContext *context,
                                        const PCB *pcb)
{
    /*
     * Um processo so pode usar varias CPUs se tiver varias threads. Mesmo
     * assim, nunca pode passar da quantidade de processadores logicos.
     */
    int limit = pcb->num_threads;

    if (limit > context->cpu_count) {
        limit = context->cpu_count;
    }

    return limit;
}

/*
 * Reserva um slot de CPU para um PCB. Em modo multiprocessador, essa funcao
 * impede ultrapassar o limite de execucoes simultaneas do mesmo processo.
 */
static bool registra_slot_execucao(SchedulerContext *context, PCB *pcb,
                                   bool somente_se_ja_estiver_rodando)
{
    bool registered = false;

    pthread_mutex_lock(&pcb->mutex);

    /*
     * running_slots conta quantas CPUs executam este PCB especifico.
     * running_processes conta quantas CPUs estao ocupadas no contexto global.
     * Os dois contadores sao atualizados juntos quando uma CPU assume o PCB.
     */
    if (pcb->state != FINISHED &&
        (!somente_se_ja_estiver_rodando || pcb->state == RUNNING) &&
        pcb->running_slots < limite_execucoes_simultaneas(context, pcb)) {
        pcb->state = RUNNING;
        pcb->running_slots++;
        context->running_processes++;
        registered = true;
    }

    pthread_mutex_unlock(&pcb->mutex);

    return registered;
}

/*
 * Procura um processo ja RUNNING que ainda possa usar outra CPU. Essa regra so
 * entra quando a fila de prontos esta vazia, preservando a preferencia por PIDs
 * diferentes no multiprocessador.
 */
static PCB *busca_processo_rodando_com_vaga(SchedulerContext *context)
{
    if (context->cpu_count <= 1) {
        return NULL;
    }

    /*
     * So usamos esta busca quando a fila de prontos esta vazia. Assim, o
     * multiprocessador prioriza processos diferentes e so divide o mesmo PID
     * entre CPUs quando nao ha outro processo pronto aguardando.
     */
    for (int i = 0; i < context->process_count; i++) {
        PCB *candidate = &context->processes[i];

        if (registra_slot_execucao(context, candidate, true)) {
            return candidate;
        }
    }

    return NULL;
}

/*
 * Simula a chegada dos processos de acordo com start_time. Quando um processo
 * chega, suas threads sao criadas e ele passa a disputar CPU na fila de prontos.
 */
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

/*
 * Bloqueia ate existir um processo escalonavel ou ate a simulacao estar
 * encerrada. Tambem centraliza a escolha inicial de acordo com a politica ativa.
 */
static PCB *aguarda_proximo_processo(SchedulerContext *context)
{
    pthread_mutex_lock(&context->mutex);

    while (true) {
        PCB *pcb = NULL;

        /*
         * A escolha do proximo processo fica concentrada aqui. FCFS e RR
         * removem o inicio da fila; prioridade procura o READY de menor
         * numero.
         */
        if (!fila_prontos_vazia(&context->ready_queue)) {
            if (context->policy == POLICY_PRIORITY_PREEMPTIVE) {
                pcb = remove_maior_prioridade_fila_prontos(&context->ready_queue);
            } else {
                pcb = remove_inicio_fila_prontos(&context->ready_queue);
            }

            if (pcb != NULL && registra_slot_execucao(context, pcb, false)) {
                pthread_mutex_unlock(&context->mutex);
                return pcb;
            }

            /*
             * O PCB removido pode ter terminado ou nao ter mais slot livre
             * em uma corrida com outro escalonador. Voltamos ao inicio do
             * laco para avaliar novamente a fila e as condicoes de parada.
             */
            continue;
        }

        /*
         * Se nao ha outro processo READY, um processador livre pode executar
         * outra thread de um processo ja em RUNNING.
         */
        pcb = busca_processo_rodando_com_vaga(context);
        if (pcb != NULL) {
            pthread_mutex_unlock(&context->mutex);
            return pcb;
        }

        if (context->generator_done && context->running_processes == 0) {
            pthread_mutex_unlock(&context->mutex);
            return NULL;
        }

        pthread_cond_wait(&context->cv, &context->mutex);
    }
}

/*
 * Libera a CPU que estava executando um PCB. Dependendo do estado final, a
 * funcao marca finalizacao, devolve o processo para READY ou apenas reduz o
 * numero de slots ativos no multiprocessador.
 */
static int libera_slot_execucao(SchedulerContext *context, PCB *pcb,
                                bool reenfileira_se_pronto,
                                bool *processo_finalizado,
                                bool *deve_logar_finalizacao)
{
    bool should_requeue = false;
    int result = 0;

    *processo_finalizado = false;
    *deve_logar_finalizacao = false;

    pthread_mutex_lock(&context->mutex);
    pthread_mutex_lock(&pcb->mutex);

    /*
     * Um slot representa uma CPU que estava executando este processo. Se
     * ainda houver outro slot ativo, o processo continua RUNNING; se este era
     * o ultimo slot e o processo nao terminou, ele volta para READY.
     */
    if (pcb->running_slots > 0) {
        pcb->running_slots--;
    }

    if (context->running_processes > 0) {
        context->running_processes--;
    }

    if (pcb->state == FINISHED || pcb->remaining_time <= 0) {
        /*
         * Finalizacao vence qualquer outra decisao. Como mais de uma CPU pode
         * estar saindo do mesmo PCB, finish_logged garante um unico log final.
         */
        pcb->remaining_time = 0;
        pcb->state = FINISHED;
        *processo_finalizado = true;

        if (!pcb->finish_logged) {
            pcb->finish_logged = true;
            *deve_logar_finalizacao = true;
        }
    } else if (reenfileira_se_pronto && pcb->running_slots == 0) {
        /*
         * O processo so volta para READY quando a ultima CPU que executava
         * esse PCB terminou seu quantum/preempcao.
         */
        pcb->state = READY;
        should_requeue = true;
    }

    pthread_cond_broadcast(&pcb->cv);
    pthread_mutex_unlock(&pcb->mutex);

    if (should_requeue) {
        result = insere_fila_prontos(&context->ready_queue, pcb);
    }

    pthread_cond_broadcast(&context->cv);

    pthread_mutex_unlock(&context->mutex);

    return result;
}

static void adiciona_log_execucao_fcfs(SchedulerContext *context, PCB *pcb,
                                       int cpu_id)
{
    if (context->cpu_count > 1) {
        adiciona_log(context->log,
                   "[FCFS] Executando processo PID %d // processador %d\n",
                   pcb->pid, cpu_id);
        return;
    }

    adiciona_log(context->log, "[FCFS] Executando processo PID %d\n",
               pcb->pid);
}

static void adiciona_log_execucao_round_robin(SchedulerContext *context,
                                              PCB *pcb, int cpu_id)
{
    if (context->cpu_count > 1) {
        adiciona_log(context->log,
                   "[RR] Executando processo PID %d com quantum %dms "
                   "// processador %d\n",
                   pcb->pid, ROUND_ROBIN_QUANTUM_MS, cpu_id);
        return;
    }

    adiciona_log(context->log,
               "[RR] Executando processo PID %d com quantum %dms\n",
               pcb->pid, ROUND_ROBIN_QUANTUM_MS);
}

static void adiciona_log_execucao_prioridade(SchedulerContext *context,
                                             PCB *pcb, int cpu_id)
{
    if (context->cpu_count > 1) {
        adiciona_log(context->log,
                     "[PRIORITY] Executando processo PID %d prioridade %d "
                     "// processador %d\n",
                     pcb->pid, pcb->priority, cpu_id);
        return;
    }

    adiciona_log(context->log,
                 "[PRIORITY] Executando processo PID %d prioridade %d \n",
                 pcb->pid, pcb->priority);
}

/*
 * Registra uma unica mensagem final mesmo com dois escalonadores terminando em
 * paralelo. Isso evita duplicidade no log do modo multiprocessador.
 */
static void registra_fim_escalonador(SchedulerContext *context)
{
    bool deve_logar = false;

    /*
     * No multiprocessador, as duas threads podem chegar ao fim quase juntas.
     * O mutex garante que somente uma registre a mensagem final.
     */
    pthread_mutex_lock(&context->mutex);

    if (!context->log_final_registrado) {
        context->log_final_registrado = true;
        deve_logar = true;
    }

    pthread_mutex_unlock(&context->mutex);

    if (deve_logar) {
        adiciona_log(context->log,
                   "Escalonador terminou execução de todos processos\n");
    }
}

/*
 * Executa FCFS: depois que o processo assume a CPU, ele permanece RUNNING ate
 * terminar. Nao ha quantum nem preempcao nessa politica.
 */
static void executa_processo_fcfs(SchedulerContext *context, PCB *pcb,
                                  int cpu_id)
{
    bool processo_finalizado = false;
    bool deve_logar_finalizacao = false;

    pthread_mutex_lock(&pcb->mutex);

    if (pcb->state != FINISHED) {
        /*
         * FCFS nao preempta. No multiprocessador, mais de uma CPU pode estar
         * esperando o mesmo PCB terminar caso ele tenha multiplas threads.
         */
        pcb->state = RUNNING;
        adiciona_log_execucao_fcfs(context, pcb, cpu_id);
        pthread_cond_broadcast(&pcb->cv);
    }

    while (pcb->state != FINISHED) {
        pthread_cond_wait(&pcb->cv, &pcb->mutex);
    }

    pthread_mutex_unlock(&pcb->mutex);

    libera_slot_execucao(context, pcb, false, &processo_finalizado,
                         &deve_logar_finalizacao);

    if (deve_logar_finalizacao) {
        adiciona_log(context->log, "[FCFS] Processo PID %d finalizado\n",
                   pcb->pid);
    }
}

/*
 * Espera o quantum de 500 ms observando periodicamente o PCB. As threads do
 * processo fazem o consumo real do tempo restante; o escalonador apenas decide
 * quando o quantum terminou ou quando o processo ja finalizou.
 */
static bool aguarda_quantum_processo(SchedulerContext *context, PCB *pcb,
                                     int start_remaining)
{
    long quantum_start = relogio_agora_ms(context->clock);
    int target_work = start_remaining;
    bool finished = false;

    if (target_work > ROUND_ROBIN_QUANTUM_MS) {
        target_work = ROUND_ROBIN_QUANTUM_MS;
    }

    /*
     * O escalonador observa o PCB em intervalos pequenos. O trabalho real e
     * descontado pelas threads do processo, sempre protegidas pelo mutex dele.
     */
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

/*
 * Executa uma rodada de Round Robin. Ao fim do quantum, o processo volta para a
 * fila se ainda tiver tempo restante e nao estiver executando em outro slot.
 */
static void executa_processo_round_robin(SchedulerContext *context, PCB *pcb,
                                         int cpu_id)
{
    int start_remaining = 0;
    bool processo_finalizado = false;
    bool deve_logar_finalizacao = false;

    pthread_mutex_lock(&pcb->mutex);

    if (pcb->state != FINISHED) {
        pcb->state = RUNNING;
        start_remaining = pcb->remaining_time;
        adiciona_log_execucao_round_robin(context, pcb, cpu_id);
        pthread_cond_broadcast(&pcb->cv);
    }

    pthread_mutex_unlock(&pcb->mutex);

    if (start_remaining <= 0) {
        libera_slot_execucao(context, pcb, false, &processo_finalizado,
                             &deve_logar_finalizacao);

        if (deve_logar_finalizacao) {
            adiciona_log(context->log, "[RR] Processo PID %d finalizado\n",
                       pcb->pid);
        }

        return;
    }

    /*
     * Cada CPU libera apenas o seu slot. O processo sera reenfileirado so se
     * ainda nao terminou e se nao houver outro slot dele em execucao.
     */
    (void)aguarda_quantum_processo(context, pcb, start_remaining);

    int result = libera_slot_execucao(context, pcb, true, &processo_finalizado,
                                      &deve_logar_finalizacao);

    if (deve_logar_finalizacao) {
        adiciona_log(context->log, "[RR] Processo PID %d finalizado\n",
                   pcb->pid);
    }

    if (processo_finalizado) {
        return;
    }

    if (result != 0) {
        finaliza_processo_apos_falha_enfileirar(pcb);
        adiciona_log(context->log,
                   "[ERRO] Falha ao reinserir processo PID %d na fila\n",
                   pcb->pid);
    }
}

/*
 * Executa prioridade preemptiva. A preempcao e avaliada apenas no fim de cada
 * quantum; se nao houver processo mais prioritario, o PCB continua na CPU.
 */
static void executa_processo_prioridade(SchedulerContext *context, PCB *pcb,
                                        int cpu_id)
{
    bool logou_execucao = false;

    /*
     * Se nenhum processo mais prioritario chegar, o mesmo PCB continua
     * ocupando a CPU por novos quanta sem voltar para a fila.
     */
    while (true) {
        int start_remaining = 0;
        bool finished = false;
        bool processo_finalizado = false;
        bool deve_logar_finalizacao = false;

        pthread_mutex_lock(&pcb->mutex);

        if (pcb->state != FINISHED) {
            pcb->state = RUNNING;
            start_remaining = pcb->remaining_time;

            if (!logou_execucao) {
                adiciona_log_execucao_prioridade(context, pcb, cpu_id);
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
        bool terminou = pcb->state == FINISHED ||
                        pcb->remaining_time <= 0 ||
                        finished;
        pthread_mutex_unlock(&pcb->mutex);

        if (terminou) {
            libera_slot_execucao(context, pcb, false, &processo_finalizado,
                                 &deve_logar_finalizacao);

            if (deve_logar_finalizacao) {
                adiciona_log(context->log,
                             "[PRIORITY] Processo PID %d finalizado\n",
                             pcb->pid);
            }

            return;
        }

        /*
         * A preempcao por prioridade so acontece ao final do quantum.
         * Se chegou processo com prioridade numericamente menor, o atual
         * volta para READY somente quando este era o ultimo slot ativo.
         */
        if (existe_prioridade_maior_fila_prontos(&context->ready_queue,
                                                 pcb->priority)) {
            int result = libera_slot_execucao(context, pcb, true,
                                              &processo_finalizado,
                                              &deve_logar_finalizacao);

            if (deve_logar_finalizacao) {
                adiciona_log(context->log,
                             "[PRIORITY] Processo PID %d finalizado\n",
                             pcb->pid);
            }

            if (!processo_finalizado && result != 0) {
                finaliza_processo_apos_falha_enfileirar(pcb);
                adiciona_log(context->log,
                             "[ERRO] Falha ao reinserir processo PID %d "
                             "na fila\n",
                             pcb->pid);
            }

            return;
        }
    }
}

/*
 * Funcao principal de cada thread escalonadora. Cada instancia representa um
 * processador logico e aplica a politica escolhida ate nao restar trabalho.
 */
void *executa_escalonador(void *arg)
{
    SchedulerArgs *scheduler_args = (SchedulerArgs *)arg;
    SchedulerContext *context = scheduler_args->context;
    int cpu_id = scheduler_args->cpu_id;

    if ((context->policy != POLICY_FCFS &&
         context->policy != POLICY_ROUND_ROBIN &&
         context->policy != POLICY_PRIORITY_PREEMPTIVE) ||
        (context->cpu_count != 1 && context->cpu_count != 2)) {
        adiciona_log(context->log,
                   "[ERRO] Quantidade de processadores invalida\n");
        marca_gerador_finalizado(context);
        return NULL;
    }

    /*
     * Loop principal do processador logico: pega um PCB pronto, aplica a
     * politica escolhida e volta a procurar trabalho ate a simulacao acabar.
     */
    while (true) {
        PCB *next = aguarda_proximo_processo(context);

        if (next == NULL) {
            break;
        }

        if (context->policy == POLICY_FCFS) {
            executa_processo_fcfs(context, next, cpu_id);
        } else if (context->policy == POLICY_ROUND_ROBIN) {
            executa_processo_round_robin(context, next, cpu_id);
        } else {
            executa_processo_prioridade(context, next, cpu_id);
        }
    }

    registra_fim_escalonador(context);

    return NULL;
}
