/*
Assignment 4
Name:Gavinikadi Aravind
Roll No: 22CS10024

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "ksocket.h"

#define BUFFER_SIZE 200
#define PORT1 5001
#define PORT2 5002
#define SENDER_PORT1 4001
#define SENDER_PORT2 4002

int main() {
    struct sockaddr_in sender_addr1, sender_addr2, recv_addr1, recv_addr2;
    char buffer[BUFFER_SIZE];
    size_t bytes_read;

    int sock_fd1 = k_socket(AF_INET, SOCK_KTP, 0);
    int sock_fd2 = k_socket(AF_INET, SOCK_KTP, 0);
    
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

    if (k_bind(sock_fd1, &sender_addr1, sizeof(sender_addr1), &recv_addr1, sizeof(recv_addr1)) < 0 ||
        k_bind(sock_fd2, &sender_addr2, sizeof(sender_addr2), &recv_addr2, sizeof(recv_addr2)) < 0) {
        perror("Binding failed");
        return 1;
    }

    FILE *file1 = fopen("input1.txt", "r");
    FILE *file2 = fopen("input2.txt", "r");
    if (!file1 || !file2) {
        perror("Cannot open input files");
        return 1;
    }

    printf("Starting transmission from both senders (press Enter)...\n");
    getchar();

    printf("Sending from input1.txt to port %d\n", PORT1);
    while ((bytes_read = fread(buffer, 1, BUFFER_SIZE, file1)) > 0) {
        int retry = 1;
        while (retry) {
            int status = k_sendto(sock_fd1, buffer, bytes_read, 0, &recv_addr1, sizeof(recv_addr1));
            if (status < 0) {
                if (errno == ENOSPACE) {
                    printf("Buffer full on sender 1, waiting...\n");
                    sleep(5);
                    continue;
                }
                perror("Send failed on sender 1");
                break;
            }
            retry = 0;
        }
    }

    printf("Sending from input2.txt to port %d\n", PORT2);
    while ((bytes_read = fread(buffer, 1, BUFFER_SIZE, file2)) > 0) {
        int retry = 1;
        while (retry) {
            int status = k_sendto(sock_fd2, buffer, bytes_read, 0, &recv_addr2, sizeof(recv_addr2));
            if (status < 0) {
                if (errno == ENOSPACE) {
                    printf("Buffer full on sender 2, waiting...\n");
                    sleep(5);
                    continue;
                }
                perror("Send failed on sender 2");
                break;
            }
            retry = 0;
        }
    }

    printf("Transmission complete - press Ctrl+C to exit\n");
    while(1) sleep(1);

    return 0;
}