#include "log.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>

#define INITIAL_LOG_CAPACITY 4096

/*
 * Garante espaco para anexar uma nova mensagem ao buffer. O log fica em memoria
 * durante a simulacao para que o programa nao precise imprimir nada no terminal.
 */
static int garantir_capacidade(LogBuffer *log, size_t extra)
{
    size_t required = log->length + extra + 1;

    if (required <= log->capacity)
    {
        return 0;
    }

    size_t new_capacity = log->capacity;
    while (new_capacity < required)
    {
        /* Crescimento exponencial evita muitos reallocs em logs maiores. */
        new_capacity *= 2;
    }

    char *new_data = realloc(log->data, new_capacity);
    if (new_data == NULL)
    {
        return -1;
    }

    log->data = new_data;
    log->capacity = new_capacity;
    return 0;
}

/*
 * Inicializa o buffer de log compartilhado entre gerador e escalonadores. O
 * mutex protege escritas concorrentes feitas por diferentes pthreads.
 */
int inicializa_log(LogBuffer *log)
{
    if (log == NULL)
    {
        return -1;
    }

    log->data = malloc(INITIAL_LOG_CAPACITY);
    if (log->data == NULL)
    {
        return -1;
    }

    log->data[0] = '\0';
    log->length = 0;
    log->capacity = INITIAL_LOG_CAPACITY;

    if (pthread_mutex_init(&log->mutex, NULL) != 0)
    {
        free(log->data);
        log->data = NULL;
        return -1;
    }

    return 0;
}

/*
 * Libera a memoria do buffer e destroi o mutex associado. Deve ser chamada
 * depois que o conteudo ja foi salvo em arquivo.
 */
void destroi_log(LogBuffer *log)
{
    if (log == NULL)
    {
        return;
    }

    free(log->data);
    pthread_mutex_destroy(&log->mutex);
}

/*
 * Anexa uma mensagem formatada ao buffer de log. A funcao usa duas passagens de
 * vsnprintf: uma para medir o tamanho necessario e outra para escrever.
 */
int adiciona_log(LogBuffer *log, const char *format, ...)
{
    if (log == NULL || format == NULL)
    {
        return -1;
    }

    va_list args;
    va_start(args, format);
    int needed = vsnprintf(NULL, 0, format, args);
    va_end(args);

    if (needed < 0)
    {
        return -1;
    }

    pthread_mutex_lock(&log->mutex);

    if (garantir_capacidade(log, (size_t)needed) != 0)
    {
        pthread_mutex_unlock(&log->mutex);
        return -1;
    }

    va_start(args, format);
    vsnprintf(log->data + log->length, log->capacity - log->length, format,
              args);
    va_end(args);

    log->length += (size_t)needed;
    pthread_mutex_unlock(&log->mutex);

    return 0;
}

/*
 * Persiste todo o buffer em log_execucao_minikernel.txt ao final da execucao,
 * cumprindo a regra de concentrar a saida em arquivo.
 */
int salva_log_em_arquivo(LogBuffer *log, const char *path)
{
    if (log == NULL || path == NULL)
    {
        return -1;
    }

    FILE *file = fopen(path, "w");
    if (file == NULL)
    {
        return -1;
    }

    pthread_mutex_lock(&log->mutex);
    size_t written = fwrite(log->data, 1, log->length, file);
    pthread_mutex_unlock(&log->mutex);

    int close_result = fclose(file);

    if (written != log->length || close_result != 0)
    {
        return -1;
    }

    return 0;
}
