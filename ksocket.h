/*
Assignment 4
Name:Gavinikadi Aravind
Roll No: 22CS10024

*/


#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>


#define ENOTBOUND 1
#define ENOSPACE 2
#define ENOMESSAGE 3
#define ERRORNP 4
#define SOCK_KTP 5
#define MAX_KTP_SOCKETS 10
#define SEND_BUF_SIZE 10
#define MSG_SIZE 512
#define DROP_PROB 0.1
#define T 5
#define MAX_SEQ_NUM 256
#define SHM_KEY 10015

typedef struct ktp_message {
    uint8_t seq_num;
    int timestamp;
    int len;
    int type;
    char data[MSG_SIZE];
} ktp_message;


typedef struct sender_window {
    int size_of_window;
    uint8_t base_seq_num;
    uint8_t next_seq_num;
    int size_of_buffer;
    int recv_window_size;
    ktp_message sender_window[SEND_BUF_SIZE];
} sender_window;


typedef struct receiver_window {
    int size_of_window;
    uint8_t base_seq_num;
    uint8_t exp_seq_num;
    int size_of_buffer;
    ktp_message receiver_window[SEND_BUF_SIZE];
} receiver_window;

typedef struct ktp_socket{
   pthread_mutex_t mutex;
   int udp_socket;
   struct  sockaddr_in  src_addr;
   struct  sockaddr_in  dest_addr;
   pid_t pid;
   sender_window swnd;
   receiver_window rwnd;
   int is_active;
   int is_binded;
}ktp_socket;


int k_socket(int domain, int type, int protocol);
int k_bind(int sockfd, const struct sockaddr_in *src_addr, socklen_t src_addrlen,  const struct sockaddr_in *dst_addr, socklen_t dst_addrlen);
ssize_t k_sendto(int sockfd, const char *buf, size_t len, int flags, const struct sockaddr_in *dest_addr, socklen_t addrlen);
ssize_t k_recvfrom(int sockfd, char *buf, size_t len, int flags,struct sockaddr_in *src_addr, socklen_t *addrlen);
int k_close(int sockfd);
extern ktp_socket *ktp_sockets;
void *receiver_thread(void *arg);
void *sender_thread(void* arg);
void send_packet(ktp_socket *i, ktp_message *pk);
int init_shared_memory();
int dropMessage(float p);