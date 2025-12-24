#include <stdio.h>
#include <stdlib.h>
#include <math.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define MAX_K 32

//структура точки на плоскости, ее координаты и кластер которому принадлежит
typedef struct {
    double x, y;
    int cluster;
} point_t;

point_t *points;
double centroids[MAX_K][2];
double sum[MAX_K][2];
int count[MAX_K];

int n, k, iters, num_threads;

pthread_mutex_t mutex;
pthread_barrier_t barrier;

//аргументы передаваемые потокам, начальный и конечный индекс
typedef struct {
    int start;
    int end;
} thread_arg_t;


void *worker(void *arg) {
    thread_arg_t *a = (thread_arg_t *)arg;

    //итерации алгоритма кластеризации
    for (int it = 0; it < iters; it++) {
        double local_sum[MAX_K][2] = {0};
        int local_count[MAX_K] = {0};
        
        //присвоение точек ближайщим центроидам
        for (int i = a->start; i < a->end; i++) {
            double min_d = 1e18;
            int best = 0;

            //поиск ближайшего центроида
            for (int c = 0; c < k; c++) {
                double dx = points[i].x - centroids[c][0];
                double dy = points[i].y - centroids[c][1];
                double d = dx * dx + dy * dy; //квадрат евклидова расстояния
                if (d < min_d) {
                    min_d = d;
                    best = c;
                }
            }
            points[i].cluster = best;
            //локальные суммы и счетчики, основные операции выполняются параллельно в итерациях, а в мьютексе только мелкие сложения, что уменьшает время блокировки
            local_sum[best][0] += points[i].x;
            local_sum[best][1] += points[i].y;
            local_count[best]++;
        }

        //критическая секция, юзаем мьютексы и барьеры, объеденяем локальные результаты
        pthread_mutex_lock(&mutex);
        for (int c = 0; c < k; c++) {
            sum[c][0] += local_sum[c][0];
            sum[c][1] += local_sum[c][1];
            count[c] += local_count[c];
        }
        pthread_mutex_unlock(&mutex);

        //ждем пока все потоки закончат обработки
        pthread_barrier_wait(&barrier);

        //пересчёт центроидов(делает один поток)
        if (a->start == 0) {
            for (int c = 0; c < k; c++) {
                if (count[c] > 0) {
                    centroids[c][0] = sum[c][0] / count[c];
                    centroids[c][1] = sum[c][1] / count[c];
                }
                sum[c][0] = sum[c][1] = 0.0;
                count[c] = 0;
            }
        }
        //синхронизируем потоки перед началом следующей итерации
        pthread_barrier_wait(&barrier);
    }
    return NULL;
}

int main(int argc, char **argv) {
    n = 100000;
    k = 4;
    iters = 20;
    num_threads = 4;

    int opt;
    while ((opt = getopt(argc, argv, "n:k:t:i:")) != -1) {
        switch (opt) {
            case 'n': n = atoi(optarg); break;
            case 'k': k = atoi(optarg); break;
            case 't': num_threads = atoi(optarg); break;
            case 'i': iters = atoi(optarg); break;
        }
    }

    points = malloc(sizeof(point_t) * n);
    srand(time(NULL));

    //генерация точек
    for (int i = 0; i < n; i++) {
        points[i].x = rand() / (double)RAND_MAX;
        points[i].y = rand() / (double)RAND_MAX;
    }

    //инициализируем центроиды начальными точками
    for (int c = 0; c < k; c++) {
        centroids[c][0] = points[c].x;
        centroids[c][1] = points[c].y;
    }

    //инициализируем мьютексы и барьеры
    pthread_mutex_init(&mutex, NULL);
    pthread_barrier_init(&barrier, NULL, num_threads);

    pthread_t threads[num_threads]; //массив идентификаторов потоков
    thread_arg_t args[num_threads]; //аргументы потоков

    int chunk = n / num_threads; //размер блока точек

    //засекаем время
    struct timespec ts1, ts2;
    clock_gettime(CLOCK_MONOTONIC, &ts1);

    //создание потоков
    for (int t = 0; t < num_threads; t++) {
        args[t].start = t * chunk;
        args[t].end = (t == num_threads - 1) ? n : (t + 1) * chunk;
        pthread_create(&threads[t], NULL, worker, &args[t]);
    }

    //ждем завершение всех потоков
    for (int t = 0; t < num_threads; t++) {
        pthread_join(threads[t], NULL);
    }

    //фиксируем время
    clock_gettime(CLOCK_MONOTONIC, &ts2);
    double time = (ts2.tv_sec - ts1.tv_sec) +
                  (ts2.tv_nsec - ts1.tv_nsec) / 1e9;

    printf("Time: %.4f sec\n", time);

    //освобождаем память
    pthread_barrier_destroy(&barrier);
    pthread_mutex_destroy(&mutex);
    free(points);
    return 0;
}
