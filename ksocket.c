/*
Assignment 4
Name:Gavinikadi Aravind
Roll No: 22CS10024

*/

#include"ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <sys/select.h>
#include <errno.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <fcntl.h>
#include <sys/file.h>
#include <signal.h>
#include <sys/time.h>


ktp_socket *ktp_sockets = NULL;


void initialize_udp_socket(){

for(int i=0;i<MAX_KTP_SOCKETS;i++){

 pthread_mutex_lock(&ktp_sockets[i].mutex);
     close(ktp_sockets[i].udp_socket);
pthread_mutex_unlock(&ktp_sockets[i].mutex);

}

}

void initialize_socket(int i){
    ktp_sockets[i].swnd.size_of_buffer = 0;
    ktp_sockets[i].swnd.size_of_window = 0;
    ktp_sockets[i].swnd.next_seq_num = 1;
    ktp_sockets[i].rwnd.size_of_buffer = 0;
    ktp_sockets[i].rwnd.exp_seq_num = 1;
    ktp_sockets[i].rwnd.base_seq_num = 0;
    ktp_sockets[i].swnd.base_seq_num = 0;
    ktp_sockets[i].swnd.recv_window_size = SEND_BUF_SIZE;
    ktp_sockets[i].pid = getpid();
    ktp_sockets[i].is_binded = -1;
    ktp_sockets[i].is_active = 1;
}
int k_socket(int domain, int type, int protocol){
   
 if (domain != AF_INET||type !=SOCK_KTP||protocol!=0)
    {
        return -1;
    }

if (ktp_sockets == NULL&&init_shared_memory()) {initialize_udp_socket(); }

   for (int i = 0; i < MAX_KTP_SOCKETS; i++)
    {
      pthread_mutex_lock(&ktp_sockets[i].mutex);
        if (ktp_sockets[i].is_active == 0)
        {   initialize_socket(i);
            pthread_mutex_unlock(&ktp_sockets[i].mutex);
            return i;
        }
        pthread_mutex_unlock(&ktp_sockets[i].mutex);
    }
 return -1;

}


int k_bind(int sockfd, const struct sockaddr_in *src_addr, socklen_t src_addrlen,  const struct sockaddr_in *dst_addr, socklen_t dst_addrlen){
  
    pthread_mutex_lock(&ktp_sockets[sockfd].mutex);

    if (!ktp_sockets[sockfd].is_active)
    {
        pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
        return -1;
    }
    if (ktp_sockets[sockfd].pid != getpid())
    {
        pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
        return -1;
    }
    ktp_sockets[sockfd].dest_addr = *dst_addr;
    ktp_sockets[sockfd].src_addr = *src_addr;
    ktp_sockets[sockfd].is_binded = 0;

    pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
    return 1;

}

ssize_t k_sendto(int sockfd, const char *buf, size_t len, int flags, const struct sockaddr_in *dest_addr, socklen_t addrlen) {

  if ((sockfd < 0) || (sockfd >= MAX_KTP_SOCKETS) || !buf || (len <= 0)) {return -1;}
   pthread_mutex_lock(&ktp_sockets[sockfd].mutex);

    if ((ktp_sockets[sockfd].pid != getpid()) || (ktp_sockets[sockfd].is_active == 0)) {
     pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
      return -1;
           }
  int total_size = ktp_sockets[sockfd].swnd.size_of_buffer + ktp_sockets[sockfd].swnd.size_of_window;
  if (total_size >= SEND_BUF_SIZE) {
   errno = ENOSPACE;
  pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
   return -1;
       }
  int window_base = ktp_sockets[sockfd].swnd.base_seq_num;
  int window_size = ktp_sockets[sockfd].swnd.size_of_window;
  int buffer_size = ktp_sockets[sockfd].swnd.size_of_buffer;
  int packet_index = (window_base + window_size + buffer_size) % SEND_BUF_SIZE;
  ktp_message *packet = &ktp_sockets[sockfd].swnd.sender_window[packet_index];
  memset(packet, 0, sizeof(ktp_message));
  packet->seq_num = ktp_sockets[sockfd].swnd.next_seq_num;
  memcpy(packet->data, buf, len);
  packet->len = len;

  ktp_sockets[sockfd].swnd.size_of_buffer++;
  ktp_sockets[sockfd].swnd.next_seq_num++;
  pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
  return len;
}

ssize_t k_recvfrom(int sockfd, char *buf, size_t len, int flags, struct sockaddr_in *src_addr, socklen_t *addrlen) {

   if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
     errno = EBADF;
     return -1;
     }

    if (!buf || len == 0) {
     errno = EINVAL;
     return -1;
    }
  pthread_mutex_lock(&ktp_sockets[sockfd].mutex);

     pid_t current_pid = getpid();
     int is_valid_process = (ktp_sockets[sockfd].pid == current_pid);
     int is_socket_active = ktp_sockets[sockfd].is_active;

   if (!is_valid_process || !is_socket_active) {
   pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
   return -1;
   }

   receiver_window *rx_buffer = &ktp_sockets[sockfd].rwnd;
   if (rx_buffer->size_of_buffer <= 0) {
   errno = ENOMESSAGE;
   pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
   return -1;
   }

  size_t buffer_position = rx_buffer->base_seq_num % SEND_BUF_SIZE;
  size_t data_available = rx_buffer->receiver_window[buffer_position].len;
  size_t transfer_size = (data_available < len) ? data_available : len;


  char *source_data = rx_buffer->receiver_window[buffer_position].data;
  memcpy(buf, source_data, transfer_size);

  if (transfer_size < data_available) {
  char *target = rx_buffer->receiver_window[buffer_position].data;
  char *source = target + transfer_size;
  const size_t remaining = data_available - transfer_size;

  memmove(target, source, remaining);
   rx_buffer->receiver_window[buffer_position].len = remaining;
  } else {
  rx_buffer->size_of_buffer--;
  rx_buffer->base_seq_num = (rx_buffer->base_seq_num + 1) % SEND_BUF_SIZE;
  rx_buffer->receiver_window[buffer_position].type = 0;
  rx_buffer->receiver_window[buffer_position].len = 0;
}

   pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
  return transfer_size;
}


int k_close(int sockfd)
{

    pthread_mutex_lock(&ktp_sockets[sockfd].mutex);

    while ((ktp_sockets[sockfd].swnd.size_of_buffer + ktp_sockets[sockfd].swnd.size_of_window) > 0)
    {
        pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
        pthread_mutex_lock(&ktp_sockets[sockfd].mutex);
    }

    while (ktp_sockets[sockfd].rwnd.size_of_buffer > 0)
    {
        pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
        pthread_mutex_lock(&ktp_sockets[sockfd].mutex);
    }

    ktp_sockets[sockfd].is_active = 0;
    ktp_sockets[sockfd].is_binded = -1;
    memset(&ktp_sockets[sockfd].rwnd, 0, sizeof(receiver_window));
    memset(&ktp_sockets[sockfd].swnd, 0, sizeof(sender_window));
    memset(&ktp_sockets[sockfd].src_addr, 0, sizeof(struct sockaddr_in));
    memset(&ktp_sockets[sockfd].dest_addr, 0, sizeof(struct sockaddr_in));

    pthread_mutex_unlock(&ktp_sockets[sockfd].mutex);
    return 1;
}




