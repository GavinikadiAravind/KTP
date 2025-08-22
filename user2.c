/*
Assignment 4
Name:Gavinikadi Aravind
Roll No: 22CS10024

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "ksocket.h"
#include <unistd.h>

#define BUFFER_SIZE 300
#define PORT1 5001
#define PORT2 5002
#define SENDER_PORT1 4001
#define SENDER_PORT2 4002

int receive_data(int sock, FILE *file, int port_num, 
                struct sockaddr_in *sender_addr, socklen_t *addr_len) {
    char buffer[BUFFER_SIZE];
    memset(buffer, 0, BUFFER_SIZE);
    
    int n = k_recvfrom(sock, buffer, BUFFER_SIZE-1, 0, sender_addr, addr_len);
    if (n > 0) {
        printf("Received %d bytes on port %d\n", n, port_num);
        fwrite(buffer, 1, n, file);
        fflush(file);
        return 1;
    }
    return 0;
}

int main() {
    struct sockaddr_in recv_addr1, recv_addr2, sender_addr1, sender_addr2;
    socklen_t addr_len = sizeof(sender_addr1);

    int sock1 = k_socket(AF_INET, SOCK_KTP, 0);
    int sock2 = k_socket(AF_INET, SOCK_KTP, 0);
    
    sender_addr1.sin_family = AF_INET;
    sender_addr1.sin_addr.s_addr = INADDR_ANY;
    sender_addr1.sin_port = htons(SENDER_PORT1);

    sender_addr2.sin_family = AF_INET;
    sender_addr2.sin_addr.s_addr = INADDR_ANY;
    sender_addr2.sin_port = htons(SENDER_PORT2);

    recv_addr1.sin_family = AF_INET;
    recv_addr1.sin_addr.s_addr = INADDR_ANY;
    recv_addr1.sin_port = htons(PORT1);

    recv_addr2.sin_family = AF_INET;
    recv_addr2.sin_addr.s_addr = INADDR_ANY;
    recv_addr2.sin_port = htons(PORT2);

    if (k_bind(sock1, &recv_addr1, sizeof(recv_addr1), &sender_addr1, sizeof(sender_addr1)) < 0 ||
        k_bind(sock2, &recv_addr2, sizeof(recv_addr2), &sender_addr2, sizeof(sender_addr2)) < 0) {
        perror("Binding failed");
        return 1;
    }

    FILE *file1 = fopen("output1.txt", "w");
    FILE *file2 = fopen("output2.txt", "w");
    if (!file1 || !file2) {
        perror("Cannot open output files");
        return 1;
    }

    printf("Listening on ports %d and %d\n", PORT1, PORT2);

    while (1) {
        int received1 = receive_data(sock1, file1, PORT1, &sender_addr1, &addr_len);
        int received2 = receive_data(sock2, file2, PORT2, &sender_addr2, &addr_len);

        if (!received1 && !received2) {
            sleep(1);
        }
    }

    return 0;
}