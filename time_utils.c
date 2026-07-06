#include "time_utils.h"

#include <unistd.h>

/*
 * Define o instante zero da simulacao. Todos os tempos de chegada e duracao sao
 * comparados contra esse marco, nao contra o horario real do sistema.
 */
void inicia_relogio(SimulationClock *clock)
{
    gettimeofday(&clock->start, NULL);
}

/*
 * Retorna quantos milissegundos se passaram desde inicia_relogio(). Essa medida
 * e usada pelo gerador de processos e pelo controle de quantum.
 */
long relogio_agora_ms(const SimulationClock *clock)
{
    struct timeval now;
    gettimeofday(&now, NULL);

    /* Tempo relativo ao inicio da simulacao, nao ao relogio absoluto do SO. */
    long seconds = now.tv_sec - clock->start.tv_sec;
    long microseconds = now.tv_usec - clock->start.tv_usec;

    return seconds * 1000L + microseconds / 1000L;
}

/*
 * Pequeno wrapper para dormir em milissegundos, deixando o restante do codigo
 * independente da unidade em microssegundos exigida por usleep().
 */
void sleep_ms(int milliseconds)
{
    if (milliseconds <= 0) {
        return;
    }

    usleep((useconds_t)milliseconds * 1000U);
}
