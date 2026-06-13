#include <arpa/inet.h>
#include <netdb.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#define PORT "6130"
#define LISTEN_BACK_LOG 10
#define MAX_EVENTS 100
#define MAX_MSG 256

#define EPOLLIN_ADD(epollfd, sockfd) add_to_efds(epollfd, sockfd, EPOLLIN)
#define EPOLLOUT_ADD(epollfd, sockfd) add_to_efds(epollfd, sockfd, EPOLLOUT)
#define EPOLL_DEL(epollfd, sockfd) del_from_efds(epollfd, sockfd)

typedef struct {
  int* data;
  int size;      // Current number of elements
  int capacity;  // Total capacity

  pthread_mutex_t mutex;
} SharedDynamicArray;

void array_init(SharedDynamicArray* arr, int capacity) {
  int* data = malloc(sizeof(int) * capacity);
  if (data == NULL) {
    fprintf(stderr, "realloc return NULL");
    exit(1);
  }

  arr->data = data;
  arr->size = 0;
  arr->capacity = capacity;
  pthread_mutex_init(&arr->mutex, NULL);
}

void array_destroy(SharedDynamicArray* arr) {
  free(arr->data);
  pthread_mutex_destroy(&arr->mutex);
}

void array_resize(SharedDynamicArray* arr, int new_capacity) {
  int* new_data = realloc(arr->data, new_capacity * sizeof(int));
  if (new_data == NULL) {
    fprintf(stderr, "realloc return NULL");
    exit(1);
  }
  arr->data = new_data;
  arr->capacity = new_capacity;
}

void array_ensure_capacity(SharedDynamicArray* arr) {
  if (arr->size >= arr->capacity) {
    // Double the capacity
    int new_capacity = arr->capacity * 2;
    array_resize(arr, new_capacity);
  }
}

void array_check(SharedDynamicArray* arr, int index) {
  if (index >= arr->size) {
    fprintf(stderr, "index must less than len");
    exit(1);
  }
}

int array_get(SharedDynamicArray* arr, int index) {
  array_check(arr, index);
  return arr->data[index];
}

int array_push(SharedDynamicArray* arr, int el) {
  pthread_mutex_lock(&arr->mutex);
  array_ensure_capacity(arr);
  arr->data[arr->size++] = el;
  pthread_mutex_unlock(&arr->mutex);
}

void array_del(SharedDynamicArray* arr, int index) {
  pthread_mutex_lock(&arr->mutex);
  array_check(arr, index);
  arr->data[index] = arr->data[arr->size - 1];
  --arr->size;
  pthread_mutex_unlock(&arr->mutex);
}

void array_del_el(SharedDynamicArray* arr, int el) {
  pthread_mutex_lock(&arr->mutex);
  for (int i = 0; i < arr->size; ++i) {
    if (arr->data[i] == el) {
      arr->data[i] = arr->data[arr->size - 1];
      --arr->size;
      break;
    }
  }
  pthread_mutex_unlock(&arr->mutex);
}

SharedDynamicArray fd_array;

void add_to_efds(int epollfd, int sockfd, uint32_t epoll_event) {
  struct epoll_event ev;
  ev.events = epoll_event;
  ev.data.fd = sockfd;

  if (epoll_ctl(epollfd, EPOLL_CTL_ADD, sockfd, &ev) == -1) {
    perror("epoll_ctl EPOLL_CTL_ADD");
    exit(EXIT_FAILURE);
  }
}

void del_from_efds(int epollfd, int sockfd) {
  if (epoll_ctl(epollfd, EPOLL_CTL_DEL, sockfd, NULL) == -1) {
    perror("epoll_ctl EPOLL_CTL_DEL");
    exit(EXIT_FAILURE);
  }
}

int get_listen_socket() {
  int gai_status, sockfd, yes = 1;
  struct addrinfo hint, *servinfo;
  struct addrinfo* p;

  memset(&hint, 0, sizeof(hint));
  hint.ai_family = AF_UNSPEC;
  hint.ai_socktype = SOCK_STREAM;
  hint.ai_flags = AI_PASSIVE;

  gai_status = getaddrinfo(NULL, PORT, &hint, &servinfo);
  if (gai_status != 0) {
    fprintf(stderr, "gai error:%s\n", gai_strerror(gai_status));
    exit(1);
  }

  for (p = servinfo; p != NULL; p = p->ai_next) {
    sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (sockfd < 0) {
      continue;
    }

    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int)) != 0) {
      perror("setsockopt");
      continue;
    }

    if (bind(sockfd, p->ai_addr, p->ai_addrlen) != 0) {
      close(sockfd);
      perror("bind");
      continue;
    }

    break;
  }

  if (p == NULL) {
    return -1;
  }

  freeaddrinfo(servinfo);

  if (listen(sockfd, LISTEN_BACK_LOG) != 0) {
    perror("listen");
    return -1;
  }

  return sockfd;
}

void print_sockaddr(struct sockaddr* in_addr) {
  char ipstr[INET6_ADDRSTRLEN];
  void* addr;
  const char* ipnstr;

  if (in_addr->sa_family == AF_INET) {
    addr = &(((struct sockaddr_in*)in_addr)->sin_addr);
    ipnstr = "IPv4";
  } else {
    addr = &(((struct sockaddr_in6*)in_addr)->sin6_addr);
    ipnstr = "IPv6";
  }

  const char* res = inet_ntop(in_addr->sa_family, addr, ipstr, sizeof(ipstr));
  printf("  %s: %s\n", ipnstr, res);
}

void handle_new_connection(int epollfd, int sockfd) {
  struct sockaddr_storage client_addr;
  socklen_t client_len = sizeof(client_addr);

  int client_fd = accept(sockfd, (struct sockaddr*)&client_addr, &client_len);
  if (client_fd == -1) {
    perror("accept");
    exit(1);
  }

  printf("epollserver: new connection ");
  print_sockaddr((struct sockaddr*)&client_addr);

  EPOLLIN_ADD(epollfd, client_fd);
  array_push(&fd_array, client_fd);
}

void handle_client_data(int epollfd, int client_fd) {
  char buf[MAX_MSG];
  int nbytes = recv(client_fd, buf, sizeof(buf), 0);

  if (nbytes <= 0) {
    if (nbytes == 0) {
      // Connection closed
      printf("epollserver: client socket %d hung up\n", client_fd);
    } else {
      perror("recv");
    }

    array_del_el(&fd_array, client_fd);
    EPOLL_DEL(epollfd, client_fd);
    close(client_fd);
  } else {
    printf("epollserver: recv from fd %d: %.*s", client_fd, nbytes, buf);

    // this is not thread-safe
    for (int i = 0; i < fd_array.size; ++i) {
      int fd = fd_array.data[i];
      if (fd != client_fd) {
        if (send(fd, buf, nbytes, 0) == -1) {
          perror("send");
        }
      }
    }
  }
}

int main(void) {
  struct epoll_event events[MAX_EVENTS];
  int sockfd, epollfd, nfds;

  array_init(&fd_array, 1);

  sockfd = get_listen_socket();
  if (sockfd == -1) {
    fprintf(stderr, "error getting listening socket\n");
    exit(1);
  }

  epollfd = epoll_create1(0);
  if (epollfd == -1) {
    perror("epoll_create1");
    exit(EXIT_FAILURE);
  }

  EPOLLIN_ADD(epollfd, sockfd);

  for (;;) {
    nfds = epoll_wait(epollfd, events, MAX_EVENTS, -1);
    if (nfds == -1) {
      perror("epoll_wait");
      exit(EXIT_FAILURE);
    }

    for (int i = 0; i < nfds; ++i) {
      if (events[i].events |= (EPOLLIN | EPOLLHUP)) {
        int fd = events[i].data.fd;
        if (fd == sockfd) {
          handle_new_connection(epollfd, sockfd);
        } else {
          handle_client_data(epollfd, fd);
        }
      }
    }
  }

  close(sockfd);
  close(epollfd);
  array_destroy(&fd_array);
  return 0;
}
