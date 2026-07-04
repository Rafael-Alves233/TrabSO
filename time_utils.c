#include "time_utils.h"

#include <unistd.h>

void inicia_relogio(SimulationClock *clock)
{
    gettimeofday(&clock->start, NULL);
}

long relogio_agora_ms(const SimulationClock *clock)
{
    struct timeval now;
    gettimeofday(&now, NULL);

    /* Tempo relativo ao inicio da simulacao, nao ao relogio absoluto do SO. */
    long seconds = now.tv_sec - clock->start.tv_sec;
    long microseconds = now.tv_usec - clock->start.tv_usec;

    return seconds * 1000L + microseconds / 1000L;
}

void sleep_ms(int milliseconds)
{
    if (milliseconds <= 0) {
        return;
    }

    usleep((useconds_t)milliseconds * 1000U);
}
