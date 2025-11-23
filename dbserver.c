
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <fcntl.h>

#include "proj2.h"

#define MAX_KEYS 200
#define MAX_VALUE_SIZE 4096

typedef struct {
    char key[31];
    int valid;      // 0=free, 1=valid, 2=busy
    int length;
} db_entry;

db_entry db_table[MAX_KEYS];
pthread_mutex_t db_mutex = PTHREAD_MUTEX_INITIALIZER;

int stats_read = 0, stats_write = 0, stats_delete = 0, stats_failed = 0;
volatile int server_running = 1;


static int g_listen_fd = -1;

//Work Queue 

typedef struct work_item {
    int sockfd;
    struct work_item *next;
} work_item;

work_item *work_queue_head = NULL;
work_item *work_queue_tail = NULL;
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;


//Database Helpers

int find_entry(const char *key) {
    for (int i = 0; i < MAX_KEYS; i++) {
        if (db_table[i].valid != 0 && strncmp(db_table[i].key, key, 30) == 0) {
            return i;
        }
    }
    return -1;
}

int find_free_entry() {
    for (int i = 0; i < MAX_KEYS; i++) {
        if (db_table[i].valid == 0) {
            return i;
        }
    }
    return -1;
}

//Request Processing

void process_connection(int sockfd) {
    struct request req;
    ssize_t n = read(sockfd, &req, sizeof(req));
    if (n != sizeof(req)) {
        close(sockfd);
        return;
    }

    req.name[30] = '\0';
    int data_len = atoi(req.len);
    char data_buf[MAX_VALUE_SIZE];

    struct request resp;
    memset(&resp, 0, sizeof(resp));
    resp.op_status = 'X';

    if (req.op_status == 'W') {
        if (data_len > MAX_VALUE_SIZE) {
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        int total = 0;
        while (total < data_len) {
            int r = read(sockfd, data_buf + total, data_len - total);
            if (r <= 0) break;
            total += r;
        }
        if (total != data_len) {
            stats_failed++;
            close(sockfd);
            return;
        }

        pthread_mutex_lock(&db_mutex);
int index = find_entry(req.name);
if (index != -1) {
    //check if the key is already busy and throw error if you are trying to get the key or rewrite the key
    if (db_table[index].valid == 2) {
        pthread_mutex_unlock(&db_mutex);
        stats_failed++;
        write(sockfd, &resp, sizeof(resp));
        close(sockfd);
        return;
    }
    // If key exists and is not busy, mark it as busy for rewriting or else the keys can get simultaneously overwritten
    db_table[index].valid = 2;
} else {
    // Key does not exist, so get a free entry
    index = find_free_entry();
    if (index == -1) {
        pthread_mutex_unlock(&db_mutex);
        stats_failed++;
        write(sockfd, &resp, sizeof(resp));
        close(sockfd);
        return;
    }
    strncpy(db_table[index].key, req.name, 30);
    db_table[index].valid = 2;
}
pthread_mutex_unlock(&db_mutex);

        usleep(random() % 10000);
        //usleep(10000000); //test for busy and valid state

        char filename[64];
        snprintf(filename, sizeof(filename), "data.%d", index);
        int fd = open(filename, O_WRONLY | O_CREAT | O_TRUNC, 0666);
        if (fd < 0) {
            perror("open");
            pthread_mutex_lock(&db_mutex);
            db_table[index].valid = 0;
            pthread_mutex_unlock(&db_mutex);
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        if (write(fd, data_buf, data_len) != data_len) {
            perror("write");
            close(fd);
            pthread_mutex_lock(&db_mutex);
            db_table[index].valid = 0;
            pthread_mutex_unlock(&db_mutex);
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        close(fd);

        pthread_mutex_lock(&db_mutex);
        db_table[index].length = data_len;
        db_table[index].valid = 1;
        pthread_mutex_unlock(&db_mutex);

        resp.op_status = 'K';
        snprintf(resp.len, sizeof(resp.len), "%d", data_len);
        stats_write++;
    }
    else if (req.op_status == 'R') {
        pthread_mutex_lock(&db_mutex);
        int index = find_entry(req.name);
        if (index == -1 || db_table[index].valid != 1) {
            pthread_mutex_unlock(&db_mutex);
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        int file_len = db_table[index].length;
        pthread_mutex_unlock(&db_mutex);

        char filename[64];
        snprintf(filename, sizeof(filename), "data.%d", index);
        int fd = open(filename, O_RDONLY);
        if (fd < 0) {
            perror("open");
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        int total = 0;
        while (total < file_len) {
            int r = read(fd, data_buf + total, file_len - total);
            if (r <= 0) break;
            total += r;
        }
        close(fd);
        if (total != file_len) {
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        resp.op_status = 'K';
        snprintf(resp.len, sizeof(resp.len), "%d", file_len);
        write(sockfd, &resp, sizeof(resp));
        write(sockfd, data_buf, file_len);
        stats_read++;
        close(sockfd);
        return;
    }
    else if (req.op_status == 'D') {
        pthread_mutex_lock(&db_mutex);
        int index = find_entry(req.name);
        if (index == -1 || db_table[index].valid != 1) {
            pthread_mutex_unlock(&db_mutex);
            stats_failed++;
            write(sockfd, &resp, sizeof(resp));
            close(sockfd);
            return;
        }
        db_table[index].valid = 0;
        pthread_mutex_unlock(&db_mutex);

        char filename[64];
        snprintf(filename, sizeof(filename), "data.%d", index);
        remove(filename);
        resp.op_status = 'K';
        stats_delete++;
    }
    else if (req.op_status == 'Q') {
        resp.op_status = 'K';
        server_running = 0;
        pthread_cond_broadcast(&queue_cond);
    }
    else {
        resp.op_status = 'X';
        stats_failed++;
    }

    write(sockfd, &resp, sizeof(resp));
    close(sockfd);
}

//Queue Function

void enqueue_connection(int sockfd) {
    work_item *item = malloc(sizeof(work_item));
    if (!item) {
        perror("malloc");
        close(sockfd);
        return;
    }
    item->sockfd = sockfd;
    item->next = NULL;

    pthread_mutex_lock(&queue_mutex);
    if (work_queue_tail == NULL) {
        work_queue_head = work_queue_tail = item;
    } else {
        work_queue_tail->next = item;
        work_queue_tail = item;
    }
    pthread_cond_signal(&queue_cond);
    pthread_mutex_unlock(&queue_mutex);
}

int dequeue_connection() {
    pthread_mutex_lock(&queue_mutex);
    while (work_queue_head == NULL && server_running) {
        pthread_cond_wait(&queue_cond, &queue_mutex);
    }
    if (!server_running && work_queue_head == NULL) {
        pthread_mutex_unlock(&queue_mutex);
        return -1;
    }
    work_item *item = work_queue_head;
    work_queue_head = item->next;
    if (work_queue_head == NULL) {
        work_queue_tail = NULL;
    }
    int sockfd = item->sockfd;
    free(item);
    pthread_mutex_unlock(&queue_mutex);
    return sockfd;
}


//Listener Thread

void *listener_thread(void *arg) {
    int port = *(int *)arg;

    g_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (g_listen_fd < 0) {
        perror("socket");
        exit(1);
    }
    int opt = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in serv_addr;
    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = INADDR_ANY;
    serv_addr.sin_port = htons(port);

    if (bind(g_listen_fd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("bind");
        exit(1);
    }
    if (listen(g_listen_fd, 10) < 0) {
        perror("listen");
        exit(1);
    }
    printf("Server listening on port %d...\n", port);

    while (server_running) {
        int client_fd = accept(g_listen_fd, NULL, NULL);
        if (client_fd < 0) {
          
            if (!server_running) {
                break;
            }
            perror("accept");
            continue;
        }
        enqueue_connection(client_fd);
    }
    close(g_listen_fd);
    return NULL;
}




//Worker Thread

void *worker_thread(void *arg) {
    while (server_running) {
        int sockfd = dequeue_connection();
        if (sockfd == -1)
            break;
        process_connection(sockfd);
    }
    return NULL;
}

//Main function

int main(int argc, char *argv[]) {
    int port = 5000;
    if (argc >= 2) {
        port = atoi(argv[1]);
    }
    srand(time(NULL));

    pthread_t listener_tid;
    if (pthread_create(&listener_tid, NULL, listener_thread, &port) != 0) {
        perror("pthread_create listener");
        exit(1);
    }

    int num_workers = 4;
    pthread_t workers[num_workers];
    for (int i = 0; i < num_workers; i++) {
        if (pthread_create(&workers[i], NULL, worker_thread, NULL) != 0) {
            perror("pthread_create worker");
            exit(1);
        }
    }

    char line[128];
    while (server_running && fgets(line, sizeof(line), stdin) != NULL) {
        line[strcspn(line, "\r\n")] = 0;
        if (strstr(line, "quit") != NULL) {
            printf("Received 'quit' command\n");
            server_running = 0;
            
            shutdown(g_listen_fd, SHUT_RDWR);
            close(g_listen_fd);

            pthread_cond_broadcast(&queue_cond);
            break;
        }
        else if (strstr(line, "stats") != NULL) {
            pthread_mutex_lock(&db_mutex);
            int used = 0;
            for (int i = 0; i < MAX_KEYS; i++) {
                if (db_table[i].valid == 1)
                    used++;
            }
            pthread_mutex_unlock(&db_mutex);
            
         int queued = 0;
    pthread_mutex_lock(&queue_mutex);
    work_item *cur = work_queue_head;
    while (cur != NULL) {
         queued++;
         cur = cur->next;
    }
    pthread_mutex_unlock(&queue_mutex);  
            
            printf("Stats:\n");
            printf("  Keys stored: %d\n", used);
            printf("  Write requests: %d\n", stats_write);
            printf("  Read requests: %d\n", stats_read);
            printf("  Delete requests: %d\n", stats_delete);
            printf("  Failed requests: %d\n", stats_failed);
            printf("  Queued requests: %d\n", queued);
        }
    }

    pthread_join(listener_tid, NULL);
    for (int i = 0; i < num_workers; i++) {
        pthread_join(workers[i], NULL);
    }

    pthread_mutex_lock(&queue_mutex);
    while (work_queue_head) {
        work_item *tmp = work_queue_head;
        work_queue_head = tmp->next;
        close(tmp->sockfd);
        free(tmp);
    }
    pthread_mutex_unlock(&queue_mutex);

    printf("Server shut down.\n");
    return 0;
}
