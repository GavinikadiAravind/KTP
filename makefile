
CC = gcc
AR = ar
CFLAGS = -Wall -g -pthread
LIBNAME = libksocket.a
OBJS = ksocket.o initksocket.o

%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

$(LIBNAME): $(OBJS)
	$(AR) rcs $(LIBNAME) $(OBJS)

user1: user1.c $(LIBNAME)
	$(CC) $(CFLAGS) user1.c -L. -lksocket -o user1

user2: user2.c $(LIBNAME)
	$(CC) $(CFLAGS) user2.c -L. -lksocket -o user2

.PHONY: clean all

all: user1 user2

clean:
	rm -f *.o $(LIBNAME) user1 user2 output1.txt output2.txt messages.txt
