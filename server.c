
#include "common.h"

#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>

int main() {

    int fd;

    printf("Demarrage du serveur...\n");

    // Creation du FIFO public
    if (mkfifo(SERVER_FIFO, 0666) == -1 && errno != EEXIST) {
        perror("mkfifo");
        return EXIT_FAILURE;
    }

    printf("FIFO pret : %s\n", SERVER_FIFO);

    // Ouverture du FIFO en lecture et ecriture
    fd = open(SERVER_FIFO, O_RDWR);

    if (fd == -1) {
        perror("open");
        return EXIT_FAILURE;
    }

    printf("Serveur en attente des messages...\n");

    message_t msg;

    while (1) {

        ssize_t n = read(fd, &msg, sizeof(message_t));

        if (n == -1) {
            if (errno == EINTR)
                continue;

            perror("read");
            break;
        }

        if (n == 0)
            continue;

        if (n == sizeof(message_t)) {
            printf("Message recu de PID %d\n", (int)msg.pid);
            printf("Pseudo : %s\n", msg.pseudo);
            printf("Texte : %s\n", msg.texte);
        }
    }

    close(fd);

    return EXIT_SUCCESS;
}
