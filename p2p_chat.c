#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <time.h>

#define MAX_PEERS 20
#define BUF 2048

typedef struct {
    int fd;
    char ip[INET_ADDRSTRLEN];
    int port;
    char name[50];
    char buffer[BUF];
    int length;
} Peer;

typedef struct {
    char ip[INET_ADDRSTRLEN];
    int port;
    time_t lastAttempt;
} Target;

Peer peers[MAX_PEERS];
Target targets[MAX_PEERS];

int peerCount = 0, targetCount = 0;
int serverSocket;

char myName[50], myIP[INET_ADDRSTRLEN];
int myPort;

/* Display message input prompt */
void showPrompt() {
    printf("\r\033[2K[%s] Enter message: ", myName);
    fflush(stdout);
}

/* Send complete message */
int sendMessage(int fd, const char *message) {
    int len = strlen(message), sent = 0;

    while (sent < len) {
        int n = send(fd, message + sent,
                     len - sent, MSG_NOSIGNAL);
        if (n <= 0)
            return -1;

        sent += n;
    }

    return 0;
}

/* Compare peer IP and port */
int isSmaller(const char *ip1, int port1,
              const char *ip2, int port2) {
    struct in_addr a, b;

    inet_pton(AF_INET, ip1, &a);
    inet_pton(AF_INET, ip2, &b);

    unsigned int x = ntohl(a.s_addr);
    unsigned int y = ntohl(b.s_addr);

    if (x != y)
        return x < y;

    return port1 < port2;
}

/* Find connected peer */
int findPeer(const char *ip, int port) {
    for (int i = 0; i < peerCount; i++)
        if (strcmp(peers[i].ip, ip) == 0 &&
            peers[i].port == port)
            return i;

    return -1;
}

/* Add peer */
int addPeer(int fd, const char *ip, int port) {
    if (peerCount >= MAX_PEERS) {
        close(fd);
        printf("\nMaximum peer limit reached.\n");
        return -1;
    }

    Peer *p = &peers[peerCount];

    memset(p, 0, sizeof(Peer));

    p->fd = fd;
    p->port = port;
    strncpy(p->ip, ip, sizeof(p->ip) - 1);

    peerCount++;

    char msg[BUF];

    snprintf(msg, sizeof(msg),
             "H|%s|%d\n", myName, myPort);

    if (sendMessage(fd, msg) < 0) {
        close(fd);
        peerCount--;
        return -1;
    }

    printf("\nConnected to peer: %s\n", ip);
    showPrompt();

    return 0;
}

/* Remove disconnected peer */
void removePeer(int index) {
    printf("\nPeer disconnected: %s\n", peers[index].ip);

    close(peers[index].fd);

    for (int i = index; i < peerCount - 1; i++)
        peers[i] = peers[i + 1];

    peerCount--;
}

/* Process received message */
int processMessage(int index, char *message) {
    if (strncmp(message, "H|", 2) == 0) {
        char name[50];
        int port;

        if (sscanf(message + 2, "%49[^|]|%d",
                   name, &port) == 2) {

            int existing = findPeer(peers[index].ip, port);

            if (existing >= 0 && existing != index)
                return -1;

            strncpy(peers[index].name, name,
                    sizeof(peers[index].name) - 1);

            peers[index].port = port;

            printf("\nPeer connected: %s (%s:%d)\n",
                   name, peers[index].ip, port);
        }
    }
    else if (strncmp(message, "M|", 2) == 0) {
        char name[50], text[BUF];

        if (sscanf(message + 2, "%49[^|]|%2047[^\n]",
                   name, text) == 2) {
            printf("\n%s: %s\n", name, text);
        }
    }

    return 0;
}

/* Handle partial TCP messages */
int processData(int index, const char *data, int n) {
    Peer *p = &peers[index];

    if (p->length + n >= BUF) {
        p->length = 0;
        return 0;
    }

    memcpy(p->buffer + p->length, data, n);
    p->length += n;
    p->buffer[p->length] = '\0';

    char *newline;
    int received = 0;

    while ((newline = strchr(p->buffer, '\n')) != NULL) {
        *newline = '\0';

        if (processMessage(index, p->buffer) < 0)
            return -1;

        int used = (int)(newline - p->buffer) + 1;

        memmove(p->buffer, p->buffer + used,
                p->length - used);

        p->length -= used;
        p->buffer[p->length] = '\0';

        received = 1;
    }

    if (received)
        showPrompt();

    return 0;
}

/* Accept incoming connection */
void acceptPeer() {
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);

    int fd = accept(serverSocket,
                    (struct sockaddr *)&addr, &len);

    if (fd < 0)
        return;

    char ip[INET_ADDRSTRLEN];

    inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));

    addPeer(fd, ip, 0);
}

/* Connect to configured peers */
void connectToPeers() {
    time_t now = time(NULL);

    for (int i = 0; i < targetCount; i++) {
        if (!isSmaller(myIP, myPort,
                       targets[i].ip, targets[i].port))
            continue;

        if (findPeer(targets[i].ip, targets[i].port) >= 0)
            continue;

        if (now - targets[i].lastAttempt < 3)
            continue;

        targets[i].lastAttempt = now;

        int fd = socket(AF_INET, SOCK_STREAM, 0);

        if (fd < 0)
            continue;

        struct sockaddr_in addr = {0};

        addr.sin_family = AF_INET;
        addr.sin_port = htons(targets[i].port);

        inet_pton(AF_INET, targets[i].ip, &addr.sin_addr);

        if (connect(fd, (struct sockaddr *)&addr,
                    sizeof(addr)) == 0) {
            addPeer(fd, targets[i].ip, targets[i].port);
        }
        else {
            close(fd);
        }
    }
}

/* Display connected peers */
void showPeers() {
    printf("\n------ Connected Peers ------\n");

    if (peerCount == 0)
        printf("No peers connected.\n");

    for (int i = 0; i < peerCount; i++) {
        printf("%d. %s (%s:%d)\n",
               i + 1,
               peers[i].name[0] ? peers[i].name : "Unknown",
               peers[i].ip,
               peers[i].port);
    }
}

/* Broadcast message */
void broadcast(char *message) {
    char packet[BUF];

    snprintf(packet, sizeof(packet),
             "M|%s|%s\n", myName, message);

    for (int i = 0; i < peerCount; i++) {
        if (sendMessage(peers[i].fd, packet) < 0) {
            removePeer(i);
            i--;
        }
    }
}

/* Main chat loop */
void runChat() {
    fd_set readfds;

    printf("\nP2P Chat started.\n");
    printf("Commands: /peers and /quit\n\n");

    showPrompt();

    while (1) {
        FD_ZERO(&readfds);

        FD_SET(serverSocket, &readfds);
        FD_SET(STDIN_FILENO, &readfds);

        int maxfd = serverSocket;

        if (STDIN_FILENO > maxfd)
            maxfd = STDIN_FILENO;

        for (int i = 0; i < peerCount; i++) {
            FD_SET(peers[i].fd, &readfds);

            if (peers[i].fd > maxfd)
                maxfd = peers[i].fd;
        }

        struct timeval timeout = {1, 0};

        int activity = select(maxfd + 1, &readfds,
                              NULL, NULL, &timeout);

        if (activity < 0)
            break;

        if (FD_ISSET(serverSocket, &readfds))
            acceptPeer();

        for (int i = 0; i < peerCount; i++) {
            if (FD_ISSET(peers[i].fd, &readfds)) {
                char data[BUF];

                int n = recv(peers[i].fd, data,
                             sizeof(data), 0);

                if (n <= 0) {
                    removePeer(i);
                    showPrompt();
                    i--;
                    continue;
                }

                if (processData(i, data, n) < 0) {
                    removePeer(i);
                    showPrompt();
                    i--;
                }
            }
        }

        if (FD_ISSET(STDIN_FILENO, &readfds)) {
            char message[BUF];

            if (fgets(message, sizeof(message), stdin) == NULL)
                break;

            message[strcspn(message, "\n")] = '\0';

            if (strcmp(message, "/quit") == 0)
                break;

            if (strcmp(message, "/peers") == 0) {
                showPeers();
                showPrompt();
                continue;
            }

            if (strlen(message) > 0)
                broadcast(message);

            showPrompt();
        }

        connectToPeers();
    }
}

/* Main function */
int main() {
    struct sockaddr_in server = {0};

    printf("Enter your name: ");
    scanf("%49s", myName);

    printf("Enter your IP address: ");
    scanf("%15s", myIP);

    printf("Enter your listening port: ");
    scanf("%d", &myPort);

    printf("Enter number of peers: ");
    scanf("%d", &targetCount);

    if (targetCount < 0 || targetCount > MAX_PEERS) {
        printf("Invalid peer count.\n");
        return 1;
    }

    for (int i = 0; i < targetCount; i++) {
        printf("Enter peer %d IP and port: ", i + 1);
        scanf("%15s %d", targets[i].ip, &targets[i].port);
        targets[i].lastAttempt = 0;
    }

    serverSocket = socket(AF_INET, SOCK_STREAM, 0);

    if (serverSocket < 0) {
        perror("Socket creation failed");
        return 1;
    }

    int opt = 1;

    setsockopt(serverSocket, SOL_SOCKET,
               SO_REUSEADDR, &opt, sizeof(opt));

    server.sin_family = AF_INET;
    server.sin_port = htons(myPort);
    server.sin_addr.s_addr = INADDR_ANY;

    if (bind(serverSocket, (struct sockaddr *)&server,
             sizeof(server)) < 0) {
        perror("Bind failed");
        close(serverSocket);
        return 1;
    }

    if (listen(serverSocket, MAX_PEERS) < 0) {
        perror("Listen failed");
        close(serverSocket);
        return 1;
    }

    printf("\nServer started on port %d\n", myPort);

    getchar();

    runChat();

    for (int i = 0; i < peerCount; i++)
        close(peers[i].fd);

    close(serverSocket);

    printf("\n Chat closed.\n");

    return 0;
}

