// mpirun --oversubscribe -np 16 ./a

#include <mpi.h>
#include <iostream>
#include <vector>
#include <cmath>

// Параметры
const int TOTAL_BYTES = 1000;  // Общий размер сообщения L
const int PACKET_SIZE = 100;   // Размер одного пакета
const int NUM_PACKETS = TOTAL_BYTES / PACKET_SIZE;

const int GRID_DIM = 4;

// Координаты цели (глобальные, чтобы функция маршрутизации их видела)
int target_x = 3;
int target_y = 3;

// Теги для разделения маршрутов
enum RouteTags {
    TAG_PATH_UPPER = 1, // Путь: Сначала Y (вправо), потом X (вниз)
    TAG_PATH_LOWER = 2  // Путь: Сначала X (вниз), потом Y (вправо)
};

// --- Логика маршрутизации ---
int get_next_hop(MPI_Comm grid_comm, int my_x, int my_y, int tag) {
    int next_coords[2] = {my_x, my_y};

    if (tag == TAG_PATH_UPPER) {
        if (my_y < target_y) {
            next_coords[1]++; 
        } else if (my_x < target_x) {
            next_coords[0]++; 
        }
    } 
    else if (tag == TAG_PATH_LOWER) {
        if (my_x < target_x) {
            next_coords[0]++; 
        } else if (my_y < target_y) {
            next_coords[1]++; 
        }
    }

    int next_rank;
    MPI_Cart_rank(grid_comm, next_coords, &next_rank);
    return next_rank;
}

int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (size != 16) {
        if (rank == 0) std::cerr << "Need 16 processes." << std::endl;
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    // Ввод координат цели
    if (rank == 0) {
        std::cout << "Enter Target X (0-3): ";
        std::cin >> target_x;
        std::cout << "Enter Target Y (0-3): ";
        std::cin >> target_y;
        
        if (target_x < 0 || target_x > 3 || target_y < 0 || target_y > 3) {
            std::cerr << "Invalid coordinates!" << std::endl;
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
    }

    // Рассылаем координаты всем
    MPI_Bcast(&target_x, 1, MPI_INT, 0, MPI_COMM_WORLD);
    MPI_Bcast(&target_y, 1, MPI_INT, 0, MPI_COMM_WORLD);

    // Топология
    MPI_Comm grid_comm;
    int dims[2] = {GRID_DIM, GRID_DIM};
    int periods[2] = {0, 0};
    MPI_Cart_create(MPI_COMM_WORLD, 2, dims, periods, 1, &grid_comm);

    int my_grid_rank;
    MPI_Comm_rank(grid_comm, &my_grid_rank);
    int coords[2];
    MPI_Cart_coords(grid_comm, my_grid_rank, 2, coords);
    int my_x = coords[0];
    int my_y = coords[1];

    char packet[PACKET_SIZE]; 
    MPI_Status status;

    // --- РОЛЬ: ОТПРАВИТЕЛЬ (0,0) ---
    if (my_x == 0 && my_y == 0) {
        if (target_x == 0 && target_y == 0) {
             MPI_Finalize(); return 0;
        }

        double start_time = MPI_Wtime();
        std::cout << "[Sender] Start. L=" << TOTAL_BYTES << ", Packets=" << NUM_PACKETS << " To: " << target_x << "," << target_y << std::endl;

        for (int i = 0; i < NUM_PACKETS; ++i) {
            int tag = (i % 2 == 0) ? TAG_PATH_UPPER : TAG_PATH_LOWER;
            int next_hop = get_next_hop(grid_comm, my_x, my_y, tag);
            MPI_Send(packet, PACKET_SIZE, MPI_CHAR, next_hop, tag, grid_comm);
        }

        // Сигналы завершения
        MPI_Send(packet, 0, MPI_CHAR, get_next_hop(grid_comm, my_x, my_y, TAG_PATH_UPPER), TAG_PATH_UPPER, grid_comm);
        MPI_Send(packet, 0, MPI_CHAR, get_next_hop(grid_comm, my_x, my_y, TAG_PATH_LOWER), TAG_PATH_LOWER, grid_comm);

        // Ждем подтверждения от цели
        int target_rank;
        int tgt_coords[2] = {target_x, target_y};
        MPI_Cart_rank(grid_comm, tgt_coords, &target_rank);
        MPI_Recv(nullptr, 0, MPI_CHAR, target_rank, 0, grid_comm, MPI_STATUS_IGNORE); 
        
        double end_time = MPI_Wtime();
        std::cout << "[Sender] Finished. Time: " << std::scientific << (end_time - start_time) << " sec." << std::endl;
    }
    
    // --- РОЛЬ: ПОЛУЧАТЕЛЬ ---
    else if (my_x == target_x && my_y == target_y) {
        int active_paths = 2; 
        while (active_paths > 0) {
            MPI_Recv(packet, PACKET_SIZE, MPI_CHAR, MPI_ANY_SOURCE, MPI_ANY_TAG, grid_comm, &status);
            int count;
            MPI_Get_count(&status, MPI_CHAR, &count); // Определяем пустое сообщение или ент
            if (count == 0) active_paths--; 
        }
        std::cout << "[Receiver] All packets received." << std::endl;
        MPI_Send(nullptr, 0, MPI_CHAR, 0, 0, grid_comm); 
    }

    // --- РОЛЬ: ТРАНЗИТНЫЙ УЗЕЛ ---
    else {
        // Проверяем, лежит ли узел реально на одном из путей.
        // Путь UPPER: идем по Row 0 до TargetY, потом вниз по Col TargetY
        bool on_upper = (my_x == 0 && my_y <= target_y) || (my_y == target_y && my_x <= target_x);
        
        // Путь LOWER: идем по Col 0 до TargetX, потом вправо по Row TargetX
        bool on_lower = (my_y == 0 && my_x <= target_x) || (my_x == target_x && my_y <= target_y);

        // Участвуем только если мы на пути
        if (on_upper || on_lower) {
            while (true) {
                MPI_Recv(packet, PACKET_SIZE, MPI_CHAR, MPI_ANY_SOURCE, MPI_ANY_TAG, grid_comm, &status);
                
                int count;
                MPI_Get_count(&status, MPI_CHAR, &count);
                int tag = status.MPI_TAG;

                int next_hop = get_next_hop(grid_comm, my_x, my_y, tag);
                MPI_Send(packet, count, MPI_CHAR, next_hop, tag, grid_comm);

                if (count == 0) break;
            }
        }
    }

    MPI_Finalize();
    return 0;
}