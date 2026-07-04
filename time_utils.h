#ifndef TIME_UTILS_H
#define TIME_UTILS_H

#include <sys/time.h>

typedef struct {
    struct timeval start;
} SimulationClock;

void inicia_relogio(SimulationClock *clock);
long relogio_agora_ms(const SimulationClock *clock);
void sleep_ms(int milliseconds);

#endif
