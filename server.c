
#include "common.h"
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>

volatile sig_atomic_t arret = 0;
void gerer_signal(int sig)
{
    (void)sig;
    arret = 1;
}

typedef struct {
    pid_t pid;
    char pseudo[MAX_PSEUDO];
    char fifo[64];
    int actif;
} client_t;

client_t clients[MAX_CLIENTS];
int nb_clients = 0;

void ajouter_client(message_t msg);
void supprimer_client(pid_t pid);


void envoyer_client(pid_t pid, message_t msg)
{
    char chemin[64];

    snprintf(chemin, sizeof(chemin),
             CLIENT_FIFO_FORMAT, (int)pid);

    int fd = open(chemin, O_WRONLY | O_NONBLOCK);

    if (fd == -1) {
        perror("Ouverture FIFO client");
        return;
    }

    ssize_t n = write(fd, &msg, sizeof(message_t));

    if (n == -1) {
        if (errno == EPIPE) {
            printf("[ERREUR] Le client %d n'a plus de lecteur.\n",
                   (int)pid);
        }
        else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            printf("[ERREUR] FIFO client plein : %d\n", (int)pid);
        }
        else {
            perror("Ecriture FIFO client");
        }
    }
    else if (n != sizeof(message_t)) {
        printf("[ERREUR] Ecriture incomplete vers %d\n",
               (int)pid);
    }

    close(fd);
}


void diffuser_public(message_t msg)
{
    for (int i = 0; i < nb_clients; i++) {

        if (clients[i].pid != msg.pid) {
            envoyer_client(clients[i].pid, msg);
        }
    }
}


void envoyer_prive(message_t msg)
{
    for (int i = 0; i < nb_clients; i++)
    {
        if (strcmp(clients[i].pseudo, msg.destinataire) == 0)
        {
            envoyer_client(clients[i].pid, msg);

            printf("[MESSAGE PRIVE] %s -> %s : %s\n",
                   msg.pseudo, msg.destinataire, msg.texte);
            return;
        }
    }

    /* Destinataire introuvable : informer l'expediteur */
    message_t reponse;
    memset(&reponse, 0, sizeof(reponse));

    reponse.type = MSG_RESPONSE;
    reponse.pid = msg.pid;

    strcpy(reponse.pseudo, "SERVEUR");

    snprintf(reponse.texte, sizeof(reponse.texte),
             "Erreur : %s n'est pas connecte.",
             msg.destinataire);

    envoyer_client(msg.pid, reponse);

    printf("[SERVEUR] Destinataire introuvable : %s\n",
           msg.destinataire);
}


void envoyer_liste(message_t msg)
{
    message_t reponse;

    memset(&reponse, 0, sizeof(reponse));

    reponse.type = MSG_RESPONSE;
    reponse.pid = msg.pid;

    strcpy(reponse.pseudo, "SERVEUR");

    strcat(reponse.texte, "Clients connectes : ");

    for (int i = 0; i < nb_clients; i++) {
        strcat(reponse.texte, clients[i].pseudo);
        strcat(reponse.texte, " ");
    }

    envoyer_client(msg.pid, reponse);

    printf("[LISTE] Envoyee a %s\n", msg.pseudo);
}

void traiter_message(message_t msg)
{
    switch (msg.type)
    {
        case MSG_CONNECT:
            ajouter_client(msg);
            break;

        case MSG_DISCONNECT:
            supprimer_client(msg.pid);
            break;

        case MSG_PUBLIC:
            diffuser_public(msg);
            printf("[MESSAGE PUBLIC] %s : %s\n",
                              msg.pseudo, msg.texte);
            break;

        case MSG_PRIVATE:
             envoyer_prive(msg);
            printf("[MESSAGE PRIVE] %s vers %s : %s\n",
                   msg.pseudo, msg.destinataire, msg.texte);
            break;

        case MSG_LIST:
             envoyer_liste(msg);
            break;

        case MSG_RESPONSE:
            printf("[REPONSE] %s\n", msg.texte);
            break;

        default:
            printf("[ERREUR] Type de message inconnu.\n");
            break;
    }
}


void ajouter_client(message_t msg)
{
    /* Verifier le nombre maximum de clients */
    if (nb_clients >= MAX_CLIENTS) {
        printf("Nombre maximum de clients atteint.\n");
        return;
    }

    /* Verifier si le PID existe deja */
    for (int i = 0; i < nb_clients; i++) {
        if (clients[i].pid == msg.pid) {
            printf("Client deja connecte.\n");
            return;
        }
    }

    /* Verifier si le pseudo est deja utilise */
    for (int i = 0; i < nb_clients; i++) {
        if (strcmp(clients[i].pseudo, msg.pseudo) == 0) {

            message_t reponse;
            memset(&reponse, 0, sizeof(reponse));

            reponse.type = MSG_DISCONNECT;
            reponse.pid = msg.pid;

            strcpy(reponse.pseudo, "SERVEUR");

            snprintf(reponse.texte, sizeof(reponse.texte),
                     "Erreur : le pseudo %s est deja utilise.",
                     msg.pseudo);

            envoyer_client(msg.pid, reponse);

            printf("[REFUS] Pseudo deja utilise : %s\n",
                   msg.pseudo);

            return;
        }
    }

    /* Ajouter le nouveau client */
    clients[nb_clients].pid = msg.pid;

    strncpy(clients[nb_clients].pseudo, msg.pseudo,
            MAX_PSEUDO - 1);

    clients[nb_clients].pseudo[MAX_PSEUDO - 1] = '\0';

    snprintf(clients[nb_clients].fifo,
             sizeof(clients[nb_clients].fifo),
             CLIENT_FIFO_FORMAT, (int)msg.pid);

    clients[nb_clients].actif = 1;

    nb_clients++;

    printf("[CONNEXION] %s connecte. Clients : %d\n",
           msg.pseudo, nb_clients);
}

void supprimer_client(pid_t pid)
{
    for (int i = 0; i < nb_clients; i++) {
        if (clients[i].pid == pid) {

            printf("[DECONNEXION] %s\n", clients[i].pseudo);

            for (int j = i; j < nb_clients - 1; j++) {
                clients[j] = clients[j + 1];
            }

            nb_clients--;
            return;
        }
    }

    printf("Client introuvable.\n");
}

int main(void)
{

    int fd;

struct sigaction sa_pipe;

memset(&sa_pipe, 0, sizeof(sa_pipe));
sa_pipe.sa_handler = SIG_IGN;
sigemptyset(&sa_pipe.sa_mask);
sa_pipe.sa_flags = 0;

sigaction(SIGPIPE, &sa_pipe, NULL);
    printf("Demarrage du serveur...\n");

     struct sigaction sa;

       memset(&sa, 0, sizeof(sa));
       sa.sa_handler = gerer_signal;
       sigemptyset(&sa.sa_mask);
       sa.sa_flags = 0;

       sigaction(SIGINT, &sa, NULL);
       if (mkfifo(SERVER_FIFO, 0666) == -1 && errno != EEXIST)
    {
        perror("mkfifo");
        return EXIT_FAILURE;
    }

    printf("FIFO pret : %s\n", SERVER_FIFO);

    fd = open(SERVER_FIFO, O_RDWR);

    if (fd == -1)
    {
        perror("open");
        return EXIT_FAILURE;
    }

    printf("Serveur en attente des messages...\n");

    message_t msg;

    while (!arret)
    {
        ssize_t n = read(fd, &msg, sizeof(message_t));

        if (n == -1)
        {
            if (errno == EINTR)
                break ;

            perror("read");
            break;
        }

        if (n == 0)
            continue;

        if (n != sizeof(message_t))
        {
            printf("[ERREUR] Message incomplet.\n");
            continue;
        }

        traiter_message(msg);
        fflush(stdout);
    }

close(fd);

unlink(SERVER_FIFO);

printf("\nArret du serveur.\n");

return EXIT_SUCCESS;
}

