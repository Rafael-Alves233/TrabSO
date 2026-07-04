# Trabalho de Sistemas Operacionais - Mini-Kernel

Mini-kernel multithread em C usando `pthread`, mutexes e variaveis de
condicao. O programa le um arquivo de entrada, simula a chegada de processos e
registra a execucao em `log_execucao_minikernel.txt`.

## Compilacao

```bash
make monoprocessador
```

```bash
make multiprocessador
```

Os dois alvos geram o executavel `trabSO`.

## Execucao

```bash
./trabSO entrada.txt
```

O programa nao solicita entrada pelo terminal e nao imprime mensagens na tela.
Toda a saida e escrita em `log_execucao_minikernel.txt`.

## Estado atual

Nesta versao, a base modular esta criada e as politicas FCFS, Round Robin e
Prioridade Preemptiva monoprocessador estao funcionais. A versao
multiprocessador sera evoluida nas proximas etapas.

## Estrutura

- `main.c`: leitura da entrada e inicializacao do mini-kernel.
- `pcb.c` / `pcb.h`: PCB, TCB e threads dos processos.
- `queue.c` / `queue.h`: fila circular de prontos protegida por mutex.
- `scheduler.c` / `scheduler.h`: gerador de processos e escalonador.
- `log.c` / `log.h`: buffer de log protegido por mutex.
- `time_utils.c` / `time_utils.h`: funcoes de tempo da simulacao.
