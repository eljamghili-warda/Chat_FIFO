
#include "common.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>

int main() {

    int fd;
    message_t msg;

    memset(&msg, 0, sizeof(msg));

    msg.type = MSG_PUBLIC;
    msg.pid = getpid();

    strcpy(msg.pseudo, "Warda lfenna heeeey !");
    strcpy(msg.texte, "Bonjour ser !");

    fd = open(SERVER_FIFO, O_WRONLY);

    if (fd == -1) {
        perror("open");
        return EXIT_FAILURE;
    }

    if (write(fd, &msg, sizeof(msg)) == -1) {
        perror("write");
        close(fd);
        return EXIT_FAILURE;
    }

    printf("Message envoye au serveur !\n");

    close(fd);

    return EXIT_SUCCESS;
}
