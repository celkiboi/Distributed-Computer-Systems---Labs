#include <mpi.h> 
#include <chrono> 
#include <cstdio> 
#include <cstdlib> 
#include <cstring> 
#include <iostream> 
#include <thread> 
#include <algorithm> 
 
// Simple helpers 
double local_time_with_offset(double offset_seconds) { 
    // MPI_Wtime() is per-process wall clock; we inject an artificial offset. 
    return MPI_Wtime() + offset_seconds; 
} 
 
void sleep_ms(int ms) { 
    std::this_thread::sleep_for(std::chrono::milliseconds(ms)); 
} 
 
// ------------------------------- 
// UNSYNCED DEMO (paradox) 
// ------------------------------- 
void run_unsynced(double off_rank0, double off_rank1) { 
    int rank, size; 
    MPI_Comm_rank(MPI_COMM_WORLD, &rank); 
    MPI_Comm_size(MPI_COMM_WORLD, &size); 
    if (size < 2) { 
        if (rank == 0) std::cerr << "Need -n 2 or more.\n"; 
        return; 
    } 
 
    const double my_off = (rank == 0) ? off_rank0 : off_rank1; 
    MPI_Barrier(MPI_COMM_WORLD); // start together 
 
    if (rank == 0) { 
        // Sender: send 3 messages to rank 1; include sender wall-time 
        for (int seq = 1; seq <= 3; ++seq) { 
            double t_send = local_time_with_offset(my_off); 
            // Send payload: [seq(int), t_send(double)] 
            int header[1] = { seq }; 
            MPI_Send(header, 1, MPI_INT, 1, 100, MPI_COMM_WORLD); 
            MPI_Send(&t_send, 1, MPI_DOUBLE, 1, 101, MPI_COMM_WORLD); 
            std::printf("[A:rank0] SENT  seq=%d wall=%.6f\n", seq, t_send); 
            std::fflush(stdout); 
            sleep_ms(300); 
        } 
        // End signal 
        int end = -1; MPI_Send(&end, 1, MPI_INT, 1, 100, MPI_COMM_WORLD); 
    } else if (rank == 1) { 
        // Receiver: log local (offset) wall-time vs sender's wall-time 
        while (true) { 
            int seq; 
            MPI_Status st1{}, st2{}; 
            MPI_Recv(&seq, 1, MPI_INT, 0, 100, MPI_COMM_WORLD, &st1); 
            if (seq == -1) break; // end 
            double sender_wall; 
            MPI_Recv(&sender_wall, 1, MPI_DOUBLE, 0, 101, MPI_COMM_WORLD, &st2); 
 
            double t_recv = local_time_with_offset(my_off); 
            std::printf("[B:rank1] RECV seq=%d recv_wall=%.6f sender_wall=%.6f\n", 
                        seq, t_recv, sender_wall); 
            std::fflush(stdout); 
        } 
    } 
} 

// ------------------------------- 
// LAMPORT DEMO (causal order) 
// ------------------------------- 
void run_lamport(double off_rank0, double off_rank1) { 
    int rank, size; 
    MPI_Comm_rank(MPI_COMM_WORLD, &rank); 
    MPI_Comm_size(MPI_COMM_WORLD, &size); 
    if (size < 2) { 
        if (rank == 0) std::cerr << "Need -n 2 or more.\n"; 
        return; 
    } 
 
    const double my_off = (rank == 0) ? off_rank0 : off_rank1; 
    int L = 0;  // Lamport clock 
 
    auto on_send = [&]() -> int { 
        return ++L; 
    }; 
    auto on_recv = [&](int L_msg) -> int { 
        L = std::max(L, L_msg) + 1; 
        return L; 
    }; 
 
    MPI_Barrier(MPI_COMM_WORLD); // start together 
 
    if (rank == 0) { 
        // Sender: send 3 messages with Lamport & wall-time 
        for (int seq = 1; seq <= 3; ++seq) { 
            int L_out = on_send(); 
            double t_send = local_time_with_offset(my_off); 
 
            // Payload parts: 
            //   header_ints: [seq, L_out] 
            int header_ints[2] = { seq, L_out }; 
            MPI_Send(header_ints, 2, MPI_INT, 1, 200, MPI_COMM_WORLD); 
            MPI_Send(&t_send, 1, MPI_DOUBLE, 1, 201, MPI_COMM_WORLD); 
 
            std::printf("[A:rank0] SENT  seq=%d L=%d wall=%.6f\n", seq, L_out, t_send); 
            std::fflush(stdout); 
            sleep_ms(300); 
        } 
        // End 
        int end_header[2] = {-1, -1}; 
        MPI_Send(end_header, 2, MPI_INT, 1, 200, MPI_COMM_WORLD); 
    } else if (rank == 1) { 
        // Receiver: update Lamport on receive and log both times 
        while (true) { 
            int header_ints[2]; 
            MPI_Status st1{}, st2{}; 
            MPI_Recv(header_ints, 2, MPI_INT, 0, 200, MPI_COMM_WORLD, &st1); 
            int seq = header_ints[0]; 
            int L_in = header_ints[1]; 
            if (seq == -1) break; 
 
            double sender_wall; 
            MPI_Recv(&sender_wall, 1, MPI_DOUBLE, 0, 201, MPI_COMM_WORLD, &st2); 
 
            double t_recv = local_time_with_offset(my_off); 
            int L_after = on_recv(L_in); 
 
            std::printf("[B:rank1] RECV seq=%d L_in=%d L_after=%d recv_wall=%.6f sender_wall=%.6f\n", 
                        seq, L_in, L_after, t_recv, sender_wall); 
            std::fflush(stdout); 
        } 
    } 
} 

// ------------------------------- 
// MAIN 
// ------------------------------- 
int main(int argc, char** argv) { 
    MPI_Init(&argc, &argv); 
 
    int rank = 0; 
    MPI_Comm_rank(MPI_COMM_WORLD, &rank); 
 
    if (argc < 4) { 
        if (rank == 0) { 
            std::cerr << "Usage: " << argv[0] 
                      << " <unsynced|lamport> <offset_rank0_sec> <offset_rank1_sec>\n"; 
        } 
        MPI_Finalize(); 
        return 1; 
    } 
 
    std::string mode = argv[1]; 
    double off0 = std::atof(argv[2]); 
    double off1 = std::atof(argv[3]); 
 
    if (mode == "unsynced") { 
        run_unsynced(off0, off1); 
    } else if (mode == "lamport") { 
        run_lamport(off0, off1); 
    } else { 
        if (rank == 0) { 
            std::cerr << "Unknown mode: " << mode << " (use 'unsynced' or 'lamport')\n"; 
        } 
        MPI_Finalize(); 
        return 2; 
    } 
 
    MPI_Finalize(); 
    return 0; 
} 
