#include <mpi.h>
#include <stdio.h>
#include <unistd.h>
#include <chrono>
#include <thread>

long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    if (rank == 0) {
        while (true) {
            long long request;
            MPI_Status status;
            MPI_Recv(&request, 1, MPI_LONG_LONG, 1, 0, MPI_COMM_WORLD, &status);

            if (request == -1) break;

            long long server_time = now_ms();
            MPI_Send(&server_time, 1, MPI_LONG_LONG, 1, 0, MPI_COMM_WORLD);
            printf("[Server] Sent time=%lld ms\n", server_time);
        }
    } else if (rank == 1) {
        for (int i = 0; i < 3; i++) {
            long long t0 = now_ms() + 2;
            long long dummy = 0;
            MPI_Send(&dummy, 1, MPI_LONG_LONG, 0, 0, MPI_COMM_WORLD);

            sleep(1);

            long long server_time;
            MPI_Status status;
            MPI_Recv(&server_time, 1, MPI_LONG_LONG, 0, 0, MPI_COMM_WORLD, &status);
            long long t1 = now_ms() + 2;

            long long RTT = t1 - t0;
            long long offset = server_time + RTT/2 - t1;

            printf("[Client] RTT=%lld ms, server_time=%lld, local_time=%lld, offset=%lld ms\n",
                   RTT, server_time, t1, offset);

            long long adjusted_time = t1 + offset;
            printf("[Client] Adjusted local_time=%lld\n", adjusted_time);

            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        // End signal
        long long end = -1;
        MPI_Send(&end, 1, MPI_LONG_LONG, 0, 0, MPI_COMM_WORLD);
    }

    MPI_Finalize();
    return 0;
}
