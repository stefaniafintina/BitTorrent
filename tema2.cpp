#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <unordered_map>
#include <string>
#include <vector>
#include <fstream>
#include <iostream>

#define TRACKER_RANK 0
#define MAX_FILES 10
#define MAX_FILENAME 15
#define HASH_SIZE 32
#define MAX_CHUNKS 100

struct DownloadArgs {
    int rank;
    std::unordered_map<std::string, std::vector<std::string>> files;
    std::vector<std::string> filesToDownload;
    pthread_mutex_t *mutex;
};

struct UploadArgs {
    int rank;
    std::unordered_map<std::string, std::vector<std::string>> files;
    pthread_mutex_t *mutex;
};

void *download_thread_func(void *arg)
{
    DownloadArgs download_args = *(DownloadArgs *)arg;
    int message = 1;
    int rank = download_args.rank;
    auto &filesToDownload = download_args.filesToDownload;
    int cnt = 0;
    
    for (const auto &filename: filesToDownload) {
        MPI_Send(&message, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);
        MPI_Send(filename.c_str(), MAX_FILENAME + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);

        int number_of_peers_in_swarm = 0;
        MPI_Recv(&number_of_peers_in_swarm, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        std::vector<int> swarmForFile (number_of_peers_in_swarm);
        for (int i = 0; i < number_of_peers_in_swarm; i++) {
            MPI_Recv(&swarmForFile[i], 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }

        int number_of_hashes = 0;
        MPI_Recv(&number_of_hashes, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        std::vector<std::string> hashes;
        for (int i = 0; i < number_of_hashes; i++) {
            char recv_hash[HASH_SIZE + 1];
            MPI_Recv(recv_hash, HASH_SIZE + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            hashes.push_back(recv_hash);
        }

        for (int segment_idx = 0; segment_idx < number_of_hashes; segment_idx++) {
            int segment_message = 2;
            MPI_Send(&segment_message, 1, MPI_INT, swarmForFile[0], 1, MPI_COMM_WORLD);
            MPI_Send(filename.c_str(), MAX_FILENAME + 1, MPI_CHAR, swarmForFile[0], 1, MPI_COMM_WORLD);
            MPI_Send(&segment_idx, 1, MPI_INT, swarmForFile[0], 1, MPI_COMM_WORLD);
        
            int confirm = -1;
            MPI_Recv(&confirm, 1, MPI_INT, swarmForFile[0], 2, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            cnt++;
            if (cnt == 10) {
                cnt = 0;
                MPI_Send(&message, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);
                MPI_Send(filename.c_str(), MAX_FILENAME + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);
                
                int number_of_peers_in_swarm = 0;
                MPI_Recv(&number_of_peers_in_swarm, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                std::vector<int> swarmForFile (number_of_peers_in_swarm);
                for (int i = 0; i < number_of_peers_in_swarm; i++) {
                    MPI_Recv(&swarmForFile[i], 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                }

                int number_of_hashes = 0;
                MPI_Recv(&number_of_hashes, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                hashes = {};
                for (int i = 0; i < number_of_hashes; i++) {
                    char recv_hash[HASH_SIZE + 1];
                    MPI_Recv(recv_hash, HASH_SIZE + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                    hashes.push_back(recv_hash);
                }
            }
            
            pthread_mutex_lock(download_args.mutex);
            download_args.files[filename].push_back(hashes[segment_idx]);
            pthread_mutex_unlock(download_args.mutex);
        }

        std::string outfile = "client" + std::to_string(rank) + "_" + filename;
        std::ofstream out(outfile);
        std::cout << outfile << "\n";

        for (int segment_idx = 0; segment_idx < number_of_hashes; segment_idx++) {
            out << hashes[segment_idx] << "\n";
        }
    }
    
    message = 2;
    MPI_Send(&message, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);

    return NULL;
}

void *upload_thread_func(void *arg)
{
    MPI_Status status;
    UploadArgs uploadArgs = *(UploadArgs *)arg;
    int rank = uploadArgs.rank;
    pthread_mutex_t *mutex = uploadArgs.mutex;
    std::unordered_map<std::string, std::vector<std::string>> files = uploadArgs.files;
    int message;

    while (true) {
        MPI_Recv(&message, 1, MPI_INT, MPI_ANY_SOURCE, 1, MPI_COMM_WORLD, &status);
        

        if (message == 2) {
            char filename[MAX_FILENAME + 1];
            MPI_Recv(filename, MAX_FILENAME + 1, MPI_CHAR, status.MPI_SOURCE, 1, MPI_COMM_WORLD, &status);

            int segment_idx;
            MPI_Recv(&segment_idx, 1, MPI_INT, status.MPI_SOURCE, 1, MPI_COMM_WORLD, &status);
        
            pthread_mutex_lock(mutex);

            if (!files.count(filename) || segment_idx > files[filename].size()) {
                pthread_mutex_unlock(mutex);
                int confirm = 0;
                MPI_Send(&confirm, 1, MPI_INT, status.MPI_SOURCE, 2, MPI_COMM_WORLD);
            } else {
                std::string &segment_data = files[filename][segment_idx];
                pthread_mutex_unlock(mutex);

                int confirm = 1;
                MPI_Send(&confirm, 1, MPI_INT, status.MPI_SOURCE, 2, MPI_COMM_WORLD);
            }

        } else if (message == 0) {
            break;
        }

    }
    return NULL;
}

void tracker(int numtasks, int rank) {
    std::unordered_map<std::string, std::vector<int>> swarm;
    std::unordered_map<std::string, std::vector<std::string>> segments_hashes;

    int nclients = 0;

    while (1) {
        MPI_Status* status = new MPI_Status();
        int message;
        if (nclients == numtasks - 1) {
            for (int i = 1; i < numtasks; i++) {
                int can_continue = 1;
                MPI_Send(&can_continue, 1, MPI_INT, i, 0, MPI_COMM_WORLD);
            }
            break;
        }

        MPI_Recv(&message, 1, MPI_INT, MPI_ANY_SOURCE, 0, MPI_COMM_WORLD, status); 

        if (message == 1) {
            nclients++;
            continue;
        }

        int no_segments;
        char filename[MAX_FILENAME + 1];
        MPI_Recv(filename, MAX_FILENAME + 1, MPI_CHAR, status->MPI_SOURCE,
                    0, MPI_COMM_WORLD, status);
        MPI_Recv(&no_segments, 1, MPI_INT, status->MPI_SOURCE, 0, MPI_COMM_WORLD, status);

        bool dontadd = segments_hashes.count(filename)? true : false;
        for (int i = 0; i < no_segments; i++) {
            char segment[HASH_SIZE + 1];
            MPI_Recv(segment, HASH_SIZE + 1, MPI_CHAR, 
                    status->MPI_SOURCE, 0, MPI_COMM_WORLD, status);
            if (!dontadd)
                segments_hashes[filename].push_back(segment);
        }

        swarm[filename].push_back(status->MPI_SOURCE);
    }

    nclients = 0;
    
    while (1) {
        MPI_Status* status = new MPI_Status();
        int message;
        int no_segments;

        if (nclients == numtasks - 1) {
            for (int i = 1; i < numtasks; i++) {
                message = 0;
                MPI_Send(&message, 1, MPI_INT, i, 1, MPI_COMM_WORLD);
            }
            break;
        }

        MPI_Recv(&message, 1, MPI_INT, MPI_ANY_SOURCE, 0, MPI_COMM_WORLD, status);     

        if (message == 0) {
            
        } else if (message == 1) {
            char filename[MAX_FILENAME + 1];
            MPI_Recv(filename, MAX_FILENAME + 1, MPI_CHAR, status->MPI_SOURCE,
                     0, MPI_COMM_WORLD, status);

            int number_of_peers_in_swarm = swarm[filename].size();
            MPI_Send(&number_of_peers_in_swarm, 1, MPI_INT, status->MPI_SOURCE, 0, MPI_COMM_WORLD);

            for (const auto &p: swarm[filename]) {
                MPI_Send(&p, 1, MPI_INT, status->MPI_SOURCE, 0, MPI_COMM_WORLD);
            }

            int number_of_hashes = segments_hashes[filename].size();
            MPI_Send(&number_of_hashes, 1, MPI_INT, status->MPI_SOURCE, 0, MPI_COMM_WORLD);

            for (const auto &h: segments_hashes[filename]) {
                MPI_Send(h.c_str(), HASH_SIZE + 1, MPI_CHAR, status->MPI_SOURCE, 0, MPI_COMM_WORLD);
            }

            swarm[filename].push_back(status->MPI_SOURCE);
        } else if (message == 2) {
            nclients++;
        }
    }

    std::cout << "Termin sunt tracker\n";
}

void peer(int numtasks, int rank) {
    pthread_t download_thread;
    pthread_t upload_thread;
    void *status;
    int r;

    std::string filename_input= "in" + std::to_string(rank) + ".txt";
    std::ifstream in(filename_input);

    int no_files; 
    in >> no_files;
    std::unordered_map<std::string, std::vector<std::string>> files;
    std::vector<std::string> files_to_upload{};


    for (int i = 0; i < no_files; i++) {
        std::string filename;
        int number_of_segments;
        in >> filename >> number_of_segments;
        int message = 0;
        files_to_upload.push_back(filename);

        MPI_Send(&message, 1,  MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);
        MPI_Send(filename.c_str(), MAX_FILENAME + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);
        MPI_Send(&number_of_segments, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);
        
        files[filename] = {};

        for (int j = 0; j < number_of_segments; j++) {
            std::string segment;
            in >> segment;
            files[filename].push_back(segment);
            MPI_Send(segment.c_str(), HASH_SIZE + 1, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);
        }    
    }

    int message = 1;
    MPI_Send(&message, 1,  MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD);

    int can_continue = 0;
    MPI_Recv(&can_continue, 1, MPI_INT, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    std::cout << rank << " " << "trec la descarcat\n";

    int number_of_files_to_download;
    in >> number_of_files_to_download;
    std::vector<std::string> files_to_download;
    std::string file_to_download;
    for (int i = 0; i < number_of_files_to_download; i++) {
        in >> file_to_download;
        files_to_download.push_back(file_to_download);
    }

    pthread_mutex_t mutex;
    pthread_mutex_init(&mutex, NULL);
    DownloadArgs downloadArgs;
    downloadArgs.files = files;
    downloadArgs.rank = rank;
    downloadArgs.filesToDownload = files_to_download;
    downloadArgs.mutex = &mutex;
    r = pthread_create(&download_thread, NULL, download_thread_func, (void *) &downloadArgs);
    if (r) {
        printf("Eroare la crearea thread-ului de download\n");
        exit(-1);
    }

    
    UploadArgs uploadArgs;
    uploadArgs.files = files;
    uploadArgs.rank = rank;
    uploadArgs.mutex = &mutex;

    r = pthread_create(&upload_thread, NULL, upload_thread_func, (void *) &uploadArgs);
    if (r) {
        printf("Eroare la crearea thread-ului de upload\n");
        exit(-1);
    }

    r = pthread_join(download_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de download\n");
        exit(-1);
    }

    r = pthread_join(upload_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de upload\n");
        exit(-1);
    }
}
 
int main (int argc, char *argv[]) {
    int numtasks, rank;
 
    int provided;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "MPI nu are suport pentru multi-threading\n");
        exit(-1);
    }
    MPI_Comm_size(MPI_COMM_WORLD, &numtasks);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    if (rank == TRACKER_RANK) {
        tracker(numtasks, rank);
    } else {
        peer(numtasks, rank);
    }

    MPI_Finalize();
}
