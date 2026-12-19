#ifndef COMMON_H
#define COMMON_H

#include <sys/types.h>

#define SERVER_FIFO "/tmp/chat_server"
#define MAX_PSEUDO 32
#define MAX_TEXT 256
#define MAX_CLIENTS 20

typedef enum {
    MSG_CONNECT = 1,
    MSG_DISCONNECT,
    MSG_PUBLIC,
    MSG_PRIVATE,
    MSG_LIST,
    MSG_RESPONSE
} message_type_t;

typedef struct {
    message_type_t type;
    pid_t pid;
    char pseudo[MAX_PSEUDO];
    char destinataire[MAX_PSEUDO];
    char texte[MAX_TEXT];
} message_t;

#define CLIENT_FIFO_FORMAT "/tmp/chat_%d"
#endif
