/*
Assignment 4
Name:Gavinikadi Aravind
Roll No: 22CS10024

*/

#include <stdio.h>
#include <stdlib.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <string.h>
#include <unistd.h>
#include "ksocket.h"
#include <time.h>
#include <sys/time.h>
#include <pthread.h>
#include <errno.h>
#include <signal.h>
#include <sys/types.h>  
#include <fcntl.h>     
#include <sys/wait.h>
     
int initializer(void); 
void init_threads(void);
extern ktp_socket *ktp_sockets;

void garbage_collector();
void send_packet(ktp_socket *fd, ktp_message *pk);
int dropMessage(float p);
void *sender_thread(void *arg);
void *receiver_thread(void *arg);


void garbage_collector() {
    const struct timespec cleanup_delay = {0, 1000000}; 

    for (int socket_index = 0; socket_index < MAX_KTP_SOCKETS; socket_index++) {
        pthread_mutex_lock(&ktp_sockets[socket_index].mutex);
        ktp_socket *current_socket = &ktp_sockets[socket_index];
        if (!current_socket->is_binded && current_socket->is_active) {
            struct sockaddr *addr = (struct sockaddr *)&current_socket->src_addr;
            socklen_t addr_len = sizeof(current_socket->src_addr);
            if (bind(current_socket->udp_socket, addr, addr_len) == 0) {
                current_socket->is_binded = 1;
                printf("Socket %d bound successfully\n", socket_index);
            }
        }
        if (current_socket->pid > 0) {
            if (kill(current_socket->pid, 0) == -1 && errno == ESRCH) {
                printf("Detected dead process for socket %d\n", socket_index);
                pthread_mutex_unlock(&current_socket->mutex);
                k_close(socket_index);
                pthread_mutex_lock(&current_socket->mutex);
                printf("Reinitializing socket %d\n", socket_index);
                close(current_socket->udp_socket);
                current_socket->udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
                if (current_socket->udp_socket >= 0) {
                    int socket_type = fcntl(current_socket->udp_socket, F_GETFL, 0);
                    if (socket_type >= 0) {
                        fcntl(current_socket->udp_socket, F_SETFL, socket_type | O_NONBLOCK);
                    }
                    current_socket->pid = 0;
                    printf("Socket %d reinitialized with fd %d\n", 
                           socket_index, current_socket->udp_socket);
                } else {
                    perror("Socket recreation failed");
                }
            }
        }
        pthread_mutex_unlock(&current_socket->mutex);
        nanosleep(&cleanup_delay, NULL);
    }
}

int init_shared_memory() {
    const size_t required_size = MAX_KTP_SOCKETS * sizeof(ktp_socket) + sizeof(pthread_mutex_t);
    int is_creator = 0;
    int shared_mem_id;
    shared_mem_id = shmget(SHM_KEY, 0, 0);
    
    if (shared_mem_id < 0) {
        shared_mem_id = shmget(SHM_KEY, required_size, IPC_CREAT | 0666);
        if (shared_mem_id < 0) {
            perror("Failed to create shared memory");
            return -1;
        }
        is_creator = 1;
        printf("Created new shared memory segment with ID: %d\n", shared_mem_id);
    }

    void *shared_mem_ptr = shmat(shared_mem_id, NULL, 0);
    if (shared_mem_ptr == (void *)-1) {
        perror("Failed to attach shared memory");
        return -1;
    }

    ktp_sockets = (ktp_socket *)shared_mem_ptr;
    printf("Process %d: Memory attached at %p\n", getpid(), shared_mem_ptr);

    if (is_creator) {
        memset(shared_mem_ptr, 0, required_size);
        pthread_mutexattr_t mutex_attr;
        if (pthread_mutexattr_init(&mutex_attr) != 0) {
            perror("Mutex attribute initialization failed");
            return -1;
        }
        pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED);
        for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
            if (pthread_mutex_init(&ktp_sockets[i].mutex, &mutex_attr) != 0) {
                printf("Failed to initialize mutex for socket %d\n", i);
                continue;
            }

            ktp_sockets[i].udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
            if (ktp_sockets[i].udp_socket < 0) {
                printf("Failed to create UDP socket %d\n", i);
                continue;
            }

            int socket_type = fcntl(ktp_sockets[i].udp_socket, F_GETFL, 0);
            if (socket_type >= 0) {
                fcntl(ktp_sockets[i].udp_socket, F_SETFL, socket_type | O_NONBLOCK);
            }
            printf("Initialized socket %d with fd %d\n", i, ktp_sockets[i].udp_socket);
        }

        pthread_mutexattr_destroy(&mutex_attr);

        printf("Starting socket management threads...\n");
        init_threads();
    }
    return is_creator;
}


void *receiver_thread(void *arg) {
    char packet_buffer[600];
    char msg_data[MSG_SIZE];
    struct sockaddr temp_addr;
    socklen_t addr_len = sizeof(temp_addr);
    fd_set active_sockets;
    struct timeval wait_time = {0, 100000};
    int max_socket_fd;

    while (1) {
        if (shmget(SHM_KEY, 0, 0) == -1) {
            printf("Shared memory detached - exiting receiver\n");
            pthread_exit(NULL);
        }

        FD_ZERO(&active_sockets);
        max_socket_fd = -1;

        for (int sock_idx = 0; sock_idx < MAX_KTP_SOCKETS; sock_idx++) {
            pthread_mutex_lock(&ktp_sockets[sock_idx].mutex);
            
            if (ktp_sockets[sock_idx].is_active && ktp_sockets[sock_idx].is_binded == 1) {
                  FD_SET(ktp_sockets[sock_idx].udp_socket, &active_sockets);
                max_socket_fd = (max_socket_fd < ktp_sockets[sock_idx].udp_socket) ?  ktp_sockets[sock_idx].udp_socket : max_socket_fd;
            }
            
            pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
        }

        if (select(max_socket_fd + 1, &active_sockets, NULL, NULL, &wait_time) <= 0) {
            continue;
        }

        for (int sock_idx = 0; sock_idx < MAX_KTP_SOCKETS; sock_idx++) {
            pthread_mutex_lock(&ktp_sockets[sock_idx].mutex);
            ktp_socket *current_socket = &ktp_sockets[sock_idx];

            if (!current_socket->is_active || !FD_ISSET(current_socket->udp_socket, &active_sockets)) {
                pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                continue;
            }

            ssize_t data_size = recvfrom(current_socket->udp_socket, packet_buffer, sizeof(packet_buffer), 0, &temp_addr, &addr_len);

            if (data_size <= 0 || (data_size > 0 && dropMessage(DROP_PROB))) {
                if(data_size > 0)printf("Dropped packet at socket %d\n",sock_idx);
                pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                continue;
            }

            int packet_type, seq_number, data_length;
            if (sscanf(packet_buffer, "%d,%d,%d", &packet_type, &seq_number, &data_length) < 3 ||data_length > MSG_SIZE || data_length < 0) {
                pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                continue;
            }
            char *data_ptr = strchr(packet_buffer, ',');

            for (int i = 0; i < 2 && data_ptr; i++) {
                data_ptr = strchr(data_ptr + 1, ',');
            }
            if (!data_ptr++) {
                pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                continue;
            }
            memcpy(msg_data, data_ptr, data_length);
            msg_data[data_length] = '\0';

            if (packet_type <= 1) {  // Data or Retransmission
                printf("Received packet %d from socket %d\n", seq_number, sock_idx);
                int exp_seq = current_socket->rwnd.exp_seq_num;
                int window_base = (exp_seq - 20 + MAX_SEQ_NUM) % MAX_SEQ_NUM;
                int window_end = (exp_seq - 1 + MAX_SEQ_NUM) % MAX_SEQ_NUM;

                // Handling duplicate packets
                if ((window_base <= window_end && seq_number >= window_base && seq_number <= window_end) ||
                    (window_base > window_end && (seq_number >= window_base || seq_number <= window_end))) {
                    ktp_message dup_ack = {0};
                    dup_ack.seq_num = window_end;
                    dup_ack.type = 2;
                    dup_ack.len = SEND_BUF_SIZE - current_socket->rwnd.size_of_buffer;
                    send_packet(current_socket, &dup_ack);
                    printf("sent duplicate ack %d  from  socket %d\n", seq_number, sock_idx);

                } else {
                    // Processing new packet
                    receiver_window *rx_window = &current_socket->rwnd;
                    int buf_idx = (rx_window->base_seq_num + rx_window->size_of_buffer + 
                                 seq_number - rx_window->exp_seq_num) % SEND_BUF_SIZE;

                    if (buf_idx >= rx_window->base_seq_num && 
                        buf_idx < (rx_window->base_seq_num + rx_window->size_of_buffer) % SEND_BUF_SIZE) {
                        pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                        continue;
                    }

                    // Storing the packet
                    ktp_message *rx_packet = &rx_window->receiver_window[buf_idx];
                    memcpy(rx_packet->data, msg_data, data_length);
                    rx_packet->type = 2;
                    rx_packet->seq_num = seq_number;
                    rx_packet->len = data_length;

                    // Handling the  expected sequence
                    if (seq_number == rx_window->exp_seq_num) {
                        int last_seq = seq_number;
                        do {
                            rx_packet->type = 1;
                            rx_window->size_of_buffer++;
                            rx_window->exp_seq_num++;
                            buf_idx = (buf_idx + 1) % SEND_BUF_SIZE;
                            last_seq = rx_packet->seq_num;
                            rx_packet = &rx_window->receiver_window[buf_idx];
                        } while (rx_packet->type == 2);

                        // Sending  cumulative acknowledgement
                        ktp_message ack_packet = {0};
                        ack_packet.seq_num = last_seq;
                        ack_packet.type = 2;
                        ack_packet.len = SEND_BUF_SIZE - rx_window->size_of_buffer;
                        send_packet(current_socket, &ack_packet);
                        printf("sending cumilative ACK from socket %d\n", sock_idx);

                    }
                }
            } else if (packet_type == 2) {  // handling ACK
                printf("Received ACK %d from socket %d\n", seq_number, sock_idx);
                sender_window *tx_window = &current_socket->swnd;
                int base_idx = tx_window->base_seq_num;
                int base_seq = tx_window->sender_window[base_idx].seq_num;

                tx_window->recv_window_size = data_length;

                // Checking  for duplicate ACKs
                int ack_start = (base_seq - 20 + MAX_SEQ_NUM) % MAX_SEQ_NUM;
                int ack_end = (base_seq - 1 + MAX_SEQ_NUM) % MAX_SEQ_NUM;
                if ((ack_start <= ack_end && seq_number >= ack_start && seq_number <= ack_end) ||
                    (ack_start > ack_end && (seq_number >= ack_start || seq_number <= ack_end)) ||
                    tx_window->size_of_window == 0) {
                    pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
                    continue;
                }

                // Updating  window based on ACK
                while (base_idx != seq_number && tx_window->size_of_window > 0) {
                    tx_window->size_of_window--;
                    base_idx = (base_idx + 1) % SEND_BUF_SIZE;
                }
                if (tx_window->size_of_window > 0) {
                    tx_window->size_of_window--;
                    base_idx = (base_idx + 1) % SEND_BUF_SIZE;
                }
                tx_window->base_seq_num = base_idx;
            }
            pthread_mutex_unlock(&ktp_sockets[sock_idx].mutex);
        }
    }
    return NULL;
}


void adjust_window_sizes(ktp_socket *sock) {
    sender_window *sw = &sock->swnd;
    
    while (1) {
        if ((sw->size_of_window < sw->recv_window_size) &&  (sw->size_of_buffer > 0)) {
            sw->size_of_window++;
            sw->size_of_buffer--;
        }
        else if ((sw->size_of_window > sw->recv_window_size) &&  (sw->size_of_buffer > 0)) {
            sw->size_of_window--;
            sw->size_of_buffer++;
        }
        else {
            break;
        }
    }
}

void transmit_pending_packets(ktp_socket *sock, int sock_id) {
    sender_window *sw = &sock->swnd;
    const int base = sw->base_seq_num;
    struct timeval tv;
    gettimeofday(&tv, NULL);
    const int current_time = tv.tv_sec;
    if (sw->recv_window_size == 0 && sw->size_of_buffer > 0) {
        ktp_message *base_packet = &sw->sender_window[base];
        if (current_time - base_packet->timestamp > 10) {
            send_packet(sock, base_packet);
        }
    }
    for (int offset = 0; offset < sw->size_of_window; offset++) {
        const int packet_index = (base + offset) % SEND_BUF_SIZE;
        ktp_message *current_packet = &sw->sender_window[packet_index];
        
        send_packet(sock, current_packet);
        printf("Transmitted packet %d from socket %d\n", 
               current_packet->seq_num, sock_id);
    }
}

void process_active_sockets(void) {
     for (int sock_id = 0; sock_id < MAX_KTP_SOCKETS; sock_id++) {
        ktp_socket *current_socket = &ktp_sockets[sock_id];
        pthread_mutex_lock(&current_socket->mutex);

        if (!current_socket->is_active || current_socket->is_binded != 1) {
            pthread_mutex_unlock(&current_socket->mutex);
            continue;
        }
        if ((current_socket->swnd.size_of_window + current_socket->swnd.size_of_buffer) == 0)
        {
            pthread_mutex_unlock(&current_socket->mutex);
            continue;
        }

        adjust_window_sizes(current_socket);
        transmit_pending_packets(current_socket, sock_id);
        pthread_mutex_unlock(&current_socket->mutex);
    }
}

void *sender_thread(void *arg) {
    struct timespec sleep_time = {0, 10000000}; 

    while (1) {
        if (shmget(SHM_KEY, 0, 0) == -1) {
            printf("Shared memory access failed - terminating sender\n");
            pthread_exit(NULL);
        }
        garbage_collector();
        process_active_sockets();
        nanosleep(&sleep_time, NULL);
    }
    return NULL;
}

void send_packet(ktp_socket *fd, ktp_message *pk)
{
    char pkdata[600];
    struct timeval tv;
    gettimeofday(&tv, NULL);
    if (pk->timestamp != 0)
    {  
        if ((tv.tv_sec - pk->timestamp) < T) 
            return;
        pk->type = 1;
    }
    gettimeofday(&tv, NULL);
    pk->timestamp = tv.tv_sec;
    sprintf(pkdata, "%d,%d,%d,%s", pk->type, pk->seq_num, pk->len, pk->data);
   

    sendto(fd->udp_socket, pkdata, sizeof(pkdata), 0,(struct sockaddr *)&fd->dest_addr, sizeof(fd->dest_addr));
}



int dropMessage(float p)
{
    static int initialized = 0;
    if (!initialized)
    {
        srand(time(NULL));
        initialized = 1;
    }
    float rand_val = (float)rand() / RAND_MAX;
    return (rand_val < p) ? 1 : 0;
}

int initializer()
{
    pthread_t sender_thread1, receiver_thread1;
    init_shared_memory();
    FILE *fp = freopen("messages.txt", "w", stdout);
    setvbuf(stdout, NULL, _IONBF, 0); 
    pthread_create(&sender_thread1, NULL, sender_thread, NULL);
    pthread_create(&receiver_thread1, NULL, receiver_thread, NULL);
    pthread_join(sender_thread1, NULL);
    pthread_join(receiver_thread1, NULL);
    return 0;
}

void init_threads()
{
    printf("Initializing socket sender and receiver threads...\n");
    if (fork() == 0)
    {
        initializer();
        exit(0);
    }
}
