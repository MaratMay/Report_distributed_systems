// Запуск: mpiexec -n 11 ./a !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
// Чтение в 2 этапа: опрос версий -> скачивание данных.

#include <mpi.h>
#include <iostream>
#include <vector>
#include <iomanip>
#include <algorithm>
#include <cstring>

// --- ПАРАМЕТРЫ ЗАДАЧИ ---
const int DATA_SIZE = 300;     // N байт
const int NUM_REPLICAS = 10;
const int NUM_WRITES = 2;
const int NUM_READS = 10;

// Временные характеристики (такты)
const int Ts = 100;
const int Tb = 1;

// Стоимость операций (Request + Response)
// 1. Операция с данными: Запрос(0) + Ответ(300) + 2*Ts
const int T_DATA_OP = (Ts + 0) + (Ts + DATA_SIZE * Tb); // 100 + 400 = 500

// 2. Операция с версией: Запрос(0) + Ответ(4 байта int) + 2*Ts
const int T_VER_OP = (Ts + 0) + (Ts + 4 * Tb);          // 100 + 104 = 204

enum Tags {
    TAG_EXIT = 0,
    TAG_WRITE = 1,      // Запись данных и версии
    TAG_READ_VER = 2,   // Запрос версии
    TAG_READ_DATA = 3   // Запрос данных
};

// Наш "файл" (Данные + Версия)
struct WritePackage {
    int version;
    char data[DATA_SIZE];
};

struct QuorumConfig { 
    int W;
    int R;
    long cost; 
};


// --- КОД СЕРВЕРА ---
void server_node() {
    char buffer[DATA_SIZE]; // Хранилище данных
    int current_version = 0; // Хранилище версии
    std::memset(buffer, 0, DATA_SIZE);

    MPI_Status status;
    
    while (true) {
        // Ждем любое сообщение
        MPI_Probe(0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
        int tag = status.MPI_TAG;

        if (tag == TAG_EXIT) {
            MPI_Recv(nullptr, 0, MPI_CHAR, 0, TAG_EXIT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            break; 
        }
        else if (tag == TAG_WRITE) {
            // Принимаем пакет (Версия + Данные)
            WritePackage pkg;
            MPI_Recv(&pkg, sizeof(pkg), MPI_CHAR, 0, TAG_WRITE, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            
            // Если пришла более новая версия - обновляем
            if (pkg.version > current_version) {
                current_version = pkg.version;
                std::memcpy(buffer, pkg.data, DATA_SIZE);
            }
            // Отправляем ACK (пустой)
            MPI_Send(nullptr, 0, MPI_CHAR, 0, 0, MPI_COMM_WORLD);
        }
        else if (tag == TAG_READ_VER) {
            // Запрос версии (только метаданные)
            MPI_Recv(nullptr, 0, MPI_CHAR, 0, TAG_READ_VER, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            MPI_Send(&current_version, 1, MPI_INT, 0, 0, MPI_COMM_WORLD);
        }
        else if (tag == TAG_READ_DATA) {
            // Запрос самих данных
            MPI_Recv(nullptr, 0, MPI_CHAR, 0, TAG_READ_DATA, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            MPI_Send(buffer, DATA_SIZE, MPI_CHAR, 0, 0, MPI_COMM_WORLD);
        }
    }
}


// --- КОД КЛИЕНТА ---
void client_node(int size) {
    if (size < NUM_REPLICAS + 1) {
        std::cerr << "Need 11 processes." << std::endl;
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    std::cout << "--- ШАГ 1: Анализ комбинаций (С учетом опроса версий) ---" << std::endl;
    std::cout << "Цена записи (W) = W * " << T_DATA_OP << " тактов" << std::endl;
    std::cout << "Цена чтения (R) = (R * " << T_VER_OP << ") + (1 * " << T_DATA_OP << ") тактов" << std::endl;
    std::cout << "---------------------------------------------" << std::endl;
    std::cout << std::setw(5) << "W" << std::setw(5) << "R" << "      Цена (такты)" << std::endl;

    QuorumConfig best = {0, 0, -1};

    // Перебор параметров
    for (int w = 1; w <= NUM_REPLICAS; ++w) {
        for (int r = 1; r <= NUM_REPLICAS; ++r) {
            // Условия согласованности
            if ((r + w > NUM_REPLICAS) && (2 * w > NUM_REPLICAS)) {
                
                // Расчет стоимости по алгоритму
                long write_cost = NUM_WRITES * (w * T_DATA_OP);
                
                // Читаем версии у R, читаем данные у 1
                long read_cost  = NUM_READS * ( (r * T_VER_OP) + (1 * T_DATA_OP) );
                
                long total_cost = write_cost + read_cost;

                std::cout << std::setw(5) << w << std::setw(5) << r << std::setw(15) << total_cost << std::endl;

                if (best.cost == -1 || total_cost < best.cost) {
                    best.W = w; best.R = r; best.cost = total_cost;
                }
            }
        }
    }
    std::cout << "---------------------------------------------" << std::endl;
    std::cout << "Оптимально: W=" << best.W << ", R=" << best.R << " (Цена: " << best.cost << ")" << std::endl << std::endl;


    std::cout << "--- ШАГ 2: Выполнение алгоритма ---" << std::endl;
    double t_start = MPI_Wtime();
    
    int my_global_version = 0;
    WritePackage wp;
    char read_buffer[DATA_SIZE];

    // 1. ОПЕРАЦИИ ЗАПИСИ
    for (int i = 0; i < NUM_WRITES; ++i) {
        my_global_version++; // Увеличиваем версию файла
        
        wp.version = my_global_version;
        std::memset(wp.data, 'A' + i, DATA_SIZE); // Симулируем работу с данными (заполняем файл )

        // Рассылаем W серверам (берем первые W по порядку)
        for (int rank = 1; rank <= best.W; ++rank) {
            MPI_Send(&wp, sizeof(wp), MPI_CHAR, rank, TAG_WRITE, MPI_COMM_WORLD);
            //Ждем ACK (имитируем шину)
            MPI_Recv(nullptr, 0, MPI_CHAR, rank, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }
    }

    // 2. ОПЕРАЦИИ ЧТЕНИЯ в 2 фазы
    for (int i = 0; i < NUM_READS; ++i) {
        
        // ФАЗА 1: Опрос версий у R серверов
        int max_ver_found = -1;
        int best_server_rank = -1;

        for (int rank = 1; rank <= best.R; ++rank) {
            MPI_Send(nullptr, 0, MPI_CHAR, rank, TAG_READ_VER, MPI_COMM_WORLD);
            
            int ver_resp;
            MPI_Recv(&ver_resp, 1, MPI_INT, rank, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            
            if (ver_resp > max_ver_found) {
                max_ver_found = ver_resp;
                best_server_rank = rank;
            }
        }

        // ФАЗА 2: Скачивание данных с лучшего сервера
        if (best_server_rank != -1) {
            MPI_Send(nullptr, 0, MPI_CHAR, best_server_rank, TAG_READ_DATA, MPI_COMM_WORLD);
            MPI_Recv(read_buffer, DATA_SIZE, MPI_CHAR, best_server_rank, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }
    }

    double t_end = MPI_Wtime();
    std::cout << "Алгоритм выполнен. Время: " << (t_end - t_start) << " сек." << std::endl;

    for (int r = 1; r <= NUM_REPLICAS; ++r) MPI_Send(nullptr, 0, MPI_CHAR, r, TAG_EXIT, MPI_COMM_WORLD);
}

int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);
    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (rank == 0) client_node(size);
    else server_node();

    MPI_Finalize();
    return 0;
}