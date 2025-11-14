#include <mpi.h> 
#include <stdio.h> 
#include <stdlib.h> 
#include <string.h> 
#include <algorithm> 
#include <unistd.h>
#include <vector>
 
// Global Lamport clock 
std::vector<int> V;
 
// TODO: Implement Lamport update rules 
int on_send(int rank) { 
    return ++V[rank];
}
 
void on_receive(const std::vector<int>& V_msg, int rank) {
    for (size_t i = 0; i < V.size(); i++) {
        V[i] = std::max(V[i], V_msg[i]);
    }
    V[rank]++;
}

void print_vector(const std::vector<int>& vec) {
    printf("[");
    for (size_t i = 0; i < vec.size(); i++) {
        printf("%d", vec[i]);
        if (i < vec.size() - 1) printf(",");
    }
    printf("]");
}
 
int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    V.assign(size, 0);

    if (rank == 0) {
        // Sender: send 3 messages
        for (int seq = 1; seq <= 3; seq++) {
            on_send(rank);
            std::vector<int> payload(size + 1);
            payload[0] = seq;
            for (int i = 0; i < size; i++) payload[i + 1] = V[i];

            MPI_Send(payload.data(), size + 1, MPI_INT, 1, 0, MPI_COMM_WORLD);
            printf("[A] Sent seq=%d V=", seq);
            print_vector(V);
            printf("\n");
            sleep(1);
        }
        std::vector<int> end(size + 1, -1);
        MPI_Send(end.data(), size + 1, MPI_INT, 1, 0, MPI_COMM_WORLD);
    }
    else if (rank == 1) {
        // Receiver: log vector clock updates
        while (true) {
            std::vector<int> payload(size + 1);
            MPI_Status status;
            MPI_Recv(payload.data(), size + 1, MPI_INT, 0, 0, MPI_COMM_WORLD, &status);

            if (payload[0] == -1) break; // end signal

            int seq = payload[0];
            std::vector<int> V_in(size);
            for (int i = 0; i < size; i++) 
                V_in[i] = payload[i + 1];

            on_receive(V_in, rank);
            printf("[B] Received seq=%d V_in=", seq);
            print_vector(V_in);
            printf(" V_after=");
            print_vector(V);
            printf("\n");
        }
    }

    MPI_Finalize();
    return 0;
}