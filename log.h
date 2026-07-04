#ifndef LOG_H
#define LOG_H

#include <stddef.h>
#include <pthread.h>

typedef struct {
    /* Buffer em memoria para evitar escrita concorrente direta no arquivo. */
    char *data;
    size_t length;
    size_t capacity;
    pthread_mutex_t mutex;
} LogBuffer;

int inicializa_log(LogBuffer *log);
void destroi_log(LogBuffer *log);
int adiciona_log(LogBuffer *log, const char *format, ...);
int salva_log_em_arquivo(LogBuffer *log, const char *path);

#endif
