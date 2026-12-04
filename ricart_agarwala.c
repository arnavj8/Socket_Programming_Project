#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>

#define MAX 10
#define CHAT 1
#define REQUEST 2
#define REPLY 3

typedef struct {
    uint32_t type, id, clock;
    char text[256];
} Message;

typedef struct {
    int id, fd, deferred, replied;
    struct sockaddr_in addr;
    pthread_t thread;
    pthread_mutex_t sendLock;
} Peer;

Peer peers[MAX];

int n, myID, requesting, inCS, replies, running = 1;
uint32_t clockValue, requestTime;

const char *sharedFile = "shared_resource.txt";

pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t condition = PTHREAD_COND_INITIALIZER;

/* Complete TCP send and receive */
int transfer(int fd, void *data, size_t size, int sending) {
    char *p = data;

    while (size) {
        ssize_t k = sending
            ? send(fd, p, size, MSG_NOSIGNAL)
            : recv(fd, p, size, 0);

        if (k <= 0)
            return -1;

        p += k;
        size -= k;
    }

    return 0;
}

/* Stop program */
void stopProgram(void) {
    pthread_mutex_lock(&lock);
    running = 0;
    pthread_cond_broadcast(&condition);
    pthread_mutex_unlock(&lock);
}

/* Increment Lamport clock */
uint32_t tick(void) {
    pthread_mutex_lock(&lock);
    uint32_t ts = ++clockValue;
    pthread_mutex_unlock(&lock);

    return ts;
}

/* Send message to a peer */
void sendMessage(Peer *p, int type,
                 uint32_t ts, const char *text) {

    Message m = {
        htonl(type), htonl(myID), htonl(ts), {0}
    };

    if (text)
        snprintf(m.text, sizeof(m.text), "%s", text);

    pthread_mutex_lock(&p->sendLock);
    int result = transfer(p->fd, &m, sizeof(m), 1);
    pthread_mutex_unlock(&p->sendLock);

    if (result < 0)
        stopProgram();
}

/* Broadcast message to all peers */
void broadcast(int type, uint32_t ts, const char *text) {
    for (int i = 0; i < n; i++)
        sendMessage(&peers[i], type, ts, text);
}

/* Receiver thread */
void *receiveMessages(void *arg) {
    Peer *p = arg;
    Message m;

    while (transfer(p->fd, &m, sizeof(m), 0) == 0) {

        m.type = ntohl(m.type);
        m.id = ntohl(m.id);
        m.clock = ntohl(m.clock);
        m.text[255] = '\0';

        if (m.id != (uint32_t)p->id ||
            m.type < CHAT || m.type > REPLY)
            break;

        pthread_mutex_lock(&lock);

        /* Update Lamport clock */
        clockValue = (clockValue > m.clock
                     ? clockValue : m.clock) + 1;

        int replyNow = 0;

        /* Normal broadcast message */
        if (m.type == CHAT) {
            printf("\nNode %u: %s\n", m.id, m.text);
        }

        /* Critical section REQUEST */
        else if (m.type == REQUEST) {

            if (inCS || (requesting &&
                (requestTime < m.clock ||
                (requestTime == m.clock &&
                 myID < p->id)))) {

                p->deferred = 1;

                printf("\nREPLY deferred for Node %d\n",
                       p->id);
            }
            else {
                replyNow = 1;
            }
        }

        /* Receive permission */
        else if (m.type == REPLY &&
                 requesting && !p->replied) {

            p->replied = 1;

            printf("\nREPLY from Node %d (%d/%d)\n",
                   p->id, ++replies, n);

            pthread_cond_signal(&condition);
        }

        pthread_mutex_unlock(&lock);

        if (replyNow)
            sendMessage(p, REPLY, tick(), NULL);
    }

    stopProgram();
    return NULL;
}

/* Ricart-Agrawala Critical Section */
void requestCS(const char *text) {
    int pending[MAX];

    pthread_mutex_lock(&lock);

    if (!running) {
        pthread_mutex_unlock(&lock);
        return;
    }

    requesting = 1;
    replies = 0;
    requestTime = ++clockValue;

    for (int i = 0; i < n; i++)
        peers[i].replied = 0;

    pthread_mutex_unlock(&lock);

    printf("\nREQUEST timestamp: %u\n", requestTime);

    /* Request permission from all nodes */
    broadcast(REQUEST, requestTime, NULL);

    pthread_mutex_lock(&lock);

    /* Wait for all replies */
    while (running && replies < n)
        pthread_cond_wait(&condition, &lock);

    if (!running) {
        requesting = 0;
        pthread_mutex_unlock(&lock);
        return;
    }

    inCS = 1;
    pthread_mutex_unlock(&lock);

    /* ===== CRITICAL SECTION START ===== */

    printf("\nNode %d ENTERED CS\n", myID);

    /* Store message in shared resource */
    FILE *fp = fopen(sharedFile, "a");

    if (fp) {
        int result = fprintf(fp,
            "Node %d | Timestamp: %u | Message: %s\n",
            myID, requestTime, text);

        int closed = fclose(fp);

        if (result >= 0 && closed == 0)
            printf("Message stored: %s\n", text);
        else
            perror("File write");
    }
    else {
        perror("Shared file");
    }

    sleep(5);

    printf("Node %d EXITED CS\n", myID);

    /* ===== CRITICAL SECTION END ===== */

    pthread_mutex_lock(&lock);

    requesting = inCS = 0;

    for (int i = 0; i < n; i++) {
        pending[i] = peers[i].deferred;
        peers[i].deferred = 0;
    }

    pthread_mutex_unlock(&lock);

    /* Send deferred replies */
    for (int i = 0; i < n; i++)
        if (pending[i])
            sendMessage(&peers[i], REPLY, tick(), NULL);
}

/* Establish TCP connections */
void connectPeers(int serverFD) {
    int incoming = 0;
    uint32_t id = htonl(myID);

    /* Connect to nodes with higher IDs */
    for (int i = 0; i < n; i++) {
        Peer *p = &peers[i];

        if (p->id < myID) {
            incoming++;
            continue;
        }

        while (1) {
            p->fd = socket(AF_INET, SOCK_STREAM, 0);

            if (p->fd >= 0) {
                if (connect(p->fd,
                    (struct sockaddr *)&p->addr,
                    sizeof(p->addr)) == 0 &&

                    transfer(p->fd, &id,
                             sizeof(id), 1) == 0)
                    break;

                close(p->fd);
            }

            sleep(1);
        }
    }

    /* Accept connections from lower IDs */
    while (incoming) {
        int fd = accept(serverFD, NULL, NULL);
        uint32_t remote;

        if (fd < 0)
            continue;

        if (transfer(fd, &remote, sizeof(remote), 0) == 0) {

            remote = ntohl(remote);

            for (int i = 0; i < n; i++) {
                if ((uint32_t)peers[i].id == remote &&
                    peers[i].id < myID &&
                    peers[i].fd == -1) {

                    peers[i].fd = fd;
                    incoming--;
                    fd = -1;
                    break;
                }
            }
        }

        if (fd >= 0)
            close(fd);
    }

    close(serverFD);

    /* Create receiver threads */
    for (int i = 0; i < n; i++) {

        if (pthread_create(&peers[i].thread, NULL,
                           receiveMessages, &peers[i])) {
            fprintf(stderr, "Thread creation failed\n");
            exit(EXIT_FAILURE);
        }

        printf("Connected to Node %d\n", peers[i].id);
    }
}

/* Read complete input line */
int readLine(char *line, int size) {
    if (!fgets(line, size, stdin))
        return 0;

    char *end = strchr(line, '\n');

    if (end)
        *end = '\0';
    else if (!feof(stdin)) {
        int ch;

        while ((ch = getchar()) != '\n' && ch != EOF) {}

        puts("Input too long");
        line[0] = '\0';
    }

    return 1;
}

/* Main application thread */
int main(int argc, char *argv[]) {
    int port, ch;
    char line[512];

    if (argc == 2)
        sharedFile = argv[1];

    printf("Enter Node ID and Port: ");

    if (scanf("%d%d", &myID, &port) != 2 ||
        myID < 0 || port < 1 || port > 65535)
        return 1;

    printf("Enter number of other nodes: ");

    if (scanf("%d", &n) != 1 || n < 1 || n >= MAX)
        return 1;

    /* Register peers */
    for (int i = 0; i < n; i++) {
        Peer *p = &peers[i];
        char ip[16];
        int peerPort;

        printf("Enter Peer ID, IP and Port: ");

        if (scanf("%d%15s%d",
                  &p->id, ip, &peerPort) != 3 ||
            p->id < 0 || p->id == myID ||
            peerPort < 1 || peerPort > 65535 ||
            inet_pton(AF_INET, ip, &p->addr.sin_addr) != 1)
            return 1;

        for (int j = 0; j < i; j++)
            if (peers[j].id == p->id)
                return 1;

        p->addr.sin_family = AF_INET;
        p->addr.sin_port = htons(peerPort);
        p->fd = -1;

        pthread_mutex_init(&p->sendLock, NULL);
    }

    while ((ch = getchar()) != '\n' && ch != EOF) {}

    /* Create server socket */
    int serverFD = socket(AF_INET, SOCK_STREAM, 0);
    int option = 1;

    if (serverFD < 0) {
        perror("Socket");
        return 1;
    }

    setsockopt(serverFD, SOL_SOCKET, SO_REUSEADDR,
               &option, sizeof(option));

    struct sockaddr_in server = {
        .sin_family = AF_INET,
        .sin_port = htons(port),
        .sin_addr.s_addr = INADDR_ANY
    };

    if (bind(serverFD, (struct sockaddr *)&server,
             sizeof(server)) < 0 ||
        listen(serverFD, MAX) < 0) {

        perror("Server");
        close(serverFD);
        return 1;
    }

    puts("Waiting for all nodes...");

    connectPeers(serverFD);

    puts("\nCommands:");
    puts("broadcast <message>");
    puts("request <message>");
    puts("status");
    puts("quit");

    /* Application commands */
    while (1) {

        pthread_mutex_lock(&lock);
        int active = running;
        pthread_mutex_unlock(&lock);

        if (!active)
            break;

        printf("\nNode %d > ", myID);
        fflush(stdout);

        if (!readLine(line, sizeof(line)))
            break;

        pthread_mutex_lock(&lock);
        active = running;
        pthread_mutex_unlock(&lock);

        if (!active || !strcmp(line, "quit"))
            break;

        /* Normal broadcast */
        if (!strncmp(line, "broadcast ", 10)) {

            if (strlen(line + 10) > 255)
                puts("Message too long");

            else if (line[10])
                broadcast(CHAT, tick(), line + 10);

            else
                puts("Enter a message");
        }

        /* Critical section request */
        else if (!strncmp(line, "request ", 8)) {

            if (line[8])
                requestCS(line + 8);
            else
                puts("Enter a message");
        }

        /* Display Lamport clock */
        else if (!strcmp(line, "status")) {

            pthread_mutex_lock(&lock);

            printf("Node %d | Lamport Clock: %u\n",
                   myID, clockValue);

            pthread_mutex_unlock(&lock);
        }

        else if (line[0])
            puts("Invalid command");
    }

    /* Cleanup */
    stopProgram();

    for (int i = 0; i < n; i++)
        shutdown(peers[i].fd, SHUT_RDWR);

    for (int i = 0; i < n; i++) {
        pthread_join(peers[i].thread, NULL);
        close(peers[i].fd);
        pthread_mutex_destroy(&peers[i].sendLock);
    }

    pthread_mutex_destroy(&lock);
    pthread_cond_destroy(&condition);

    return 0;
}

