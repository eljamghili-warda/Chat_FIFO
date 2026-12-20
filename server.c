/*
 * server.c — Serveur central du chat par tubes nommés (FIFO)
 * Mini-projet Sujet 6 — Partie : Warda El Jamghili
 *
 * Fonctionnement :
 *   - Le serveur crée le FIFO public /tmp/chat_server avec mkfifo().
 *   - Les clients y écrivent leurs messages (CONNECT, PUBLIC, PRIVATE,
 *     LIST, DISCONNECT) ; le serveur les lit avec read().
 *   - Pour répondre, le serveur ouvre le FIFO privé /tmp/chat_<pid> du
 *     client, y écrit UN message, puis le referme.
 *   - Un client qui a disparu (FIFO sans lecteur) est retiré de la liste.
 *   - À l'arrêt (SIGINT / SIGTERM), les clients sont prévenus, puis le
 *     FIFO public est fermé et supprimé avec unlink().
 */

#include "common.h"
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <poll.h>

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


/* Envoie un message au FIFO privé d'un client.
 * Retourne  0 : message écrit,
 *          -1 : échec temporaire (FIFO plein, erreur diverse),
 *          -2 : le client n'existe plus (plus de lecteur / FIFO supprimé). */
int envoyer_client(pid_t pid, message_t msg)
{
    char chemin[64];
    int resultat = 0;

    snprintf(chemin, sizeof(chemin),
             CLIENT_FIFO_FORMAT, (int)pid);

    int fd = open(chemin, O_WRONLY | O_NONBLOCK);

    if (fd == -1) {
        /* ENXIO : aucun lecteur ; ENOENT : FIFO supprimé -> client mort */
        if (errno == ENXIO || errno == ENOENT) {
            printf("[ERREUR] Client %d injoignable.\n", (int)pid);
            return -2;
        }
        perror("Ouverture FIFO client");
        return -1;
    }

    ssize_t n = write(fd, &msg, sizeof(message_t));

    if (n == -1) {
        if (errno == EPIPE) {
            printf("[ERREUR] Le client %d n'a plus de lecteur.\n",
                   (int)pid);
            resultat = -2;
        }
        else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            printf("[ERREUR] FIFO client plein : %d\n", (int)pid);
            resultat = -1;
        }
        else {
            perror("Ecriture FIFO client");
            resultat = -1;
        }
    }
    else if (n != (ssize_t)sizeof(message_t)) {
        printf("[ERREUR] Ecriture incomplete vers %d\n",
               (int)pid);
        resultat = -1;
    }

    if (close(fd) == -1)
        perror("close FIFO client");

    return resultat;
}


/* Vrai si ce PID correspond à un client connecté. */
int client_connu(pid_t pid)
{
    for (int i = 0; i < nb_clients; i++) {
        if (clients[i].pid == pid)
            return 1;
    }
    return 0;
}


void diffuser_public(message_t msg)
{
    /* Pas de i++ dans le for : si un client mort est retiré, les
     * suivants se décalent d'une case et on doit relire la même case. */
    for (int i = 0; i < nb_clients; ) {

        if (clients[i].pid != msg.pid) {
            pid_t pid = clients[i].pid;

            if (envoyer_client(pid, msg) == -2) {
                supprimer_client(pid);
                continue;
            }
        }
        i++;
    }
}


void envoyer_prive(message_t msg)
{
    for (int i = 0; i < nb_clients; i++)
    {
        if (strcmp(clients[i].pseudo, msg.destinataire) == 0)
        {
            pid_t pid = clients[i].pid;

            if (envoyer_client(pid, msg) == -2)
                supprimer_client(pid);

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
             "Erreur : %.*s n'est pas connecte.",
             MAX_PSEUDO - 1, msg.destinataire);

    envoyer_client(msg.pid, reponse);

    printf("[SERVEUR] Destinataire introuvable : %s\n",
           msg.destinataire);
}


void envoyer_liste(message_t msg)
{
    message_t reponse;
    size_t pos;

    memset(&reponse, 0, sizeof(reponse));

    reponse.type = MSG_RESPONSE;
    reponse.pid = msg.pid;

    strcpy(reponse.pseudo, "SERVEUR");

    /* Construction de la liste avec contrôle de taille : le champ
     * texte ne fait que MAX_TEXT octets, alors que MAX_CLIENTS pseudos
     * peuvent le dépasser. */
    pos = (size_t)snprintf(reponse.texte, sizeof(reponse.texte),
                           "Clients connectes : ");

    for (int i = 0; i < nb_clients; i++) {
        /* On garde de la place pour " ..." et le '\0'. */
        if (pos + strlen(clients[i].pseudo) + 6 >= sizeof(reponse.texte)) {
            snprintf(reponse.texte + pos, sizeof(reponse.texte) - pos,
                     "...");
            break;
        }
        pos += (size_t)snprintf(reponse.texte + pos,
                                sizeof(reponse.texte) - pos,
                                "%s ", clients[i].pseudo);
    }

    envoyer_client(msg.pid, reponse);

    printf("[LISTE] Envoyee a %s\n", msg.pseudo);
}

void traiter_message(message_t msg)
{
    /* Sécurité : on force la fin des chaînes reçues. */
    msg.pseudo[MAX_PSEUDO - 1] = '\0';
    msg.destinataire[MAX_PSEUDO - 1] = '\0';
    msg.texte[MAX_TEXT - 1] = '\0';

    /* Seuls les clients connectés peuvent envoyer ces types de message. */
    if ((msg.type == MSG_PUBLIC || msg.type == MSG_PRIVATE ||
         msg.type == MSG_LIST) && !client_connu(msg.pid)) {
        printf("[ERREUR] Message d'un client non connecte (pid %d).\n",
               (int)msg.pid);
        return;
    }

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
            /* L'affichage est fait dans envoyer_prive(). */
            envoyer_prive(msg);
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
        message_t reponse;
        memset(&reponse, 0, sizeof(reponse));

        reponse.type = MSG_DISCONNECT;
        reponse.pid = msg.pid;

        strcpy(reponse.pseudo, "SERVEUR");

        snprintf(reponse.texte, sizeof(reponse.texte),
                 "Erreur : serveur plein (%d clients maximum).",
                 MAX_CLIENTS);

        envoyer_client(msg.pid, reponse);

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


/* Prévient tous les clients que le serveur s'arrête. */
void prevenir_clients_arret(void)
{
    for (int i = 0; i < nb_clients; i++) {
        message_t m;
        memset(&m, 0, sizeof(m));

        m.type = MSG_DISCONNECT;
        m.pid = clients[i].pid;

        strcpy(m.pseudo, "SERVEUR");
        snprintf(m.texte, sizeof(m.texte), "Arret du serveur.");

        envoyer_client(clients[i].pid, m);
    }
    nb_clients = 0;
}

int main(void)
{

    int fd;

struct sigaction sa_pipe;

memset(&sa_pipe, 0, sizeof(sa_pipe));
sa_pipe.sa_handler = SIG_IGN;
sigemptyset(&sa_pipe.sa_mask);
sa_pipe.sa_flags = 0;

if (sigaction(SIGPIPE, &sa_pipe, NULL) == -1) {
    perror("sigaction SIGPIPE");
    return EXIT_FAILURE;
}
    printf("Demarrage du serveur...\n");

     struct sigaction sa;

       memset(&sa, 0, sizeof(sa));
       sa.sa_handler = gerer_signal;
       sigemptyset(&sa.sa_mask);
       sa.sa_flags = 0;

       if (sigaction(SIGINT, &sa, NULL) == -1 ||
           sigaction(SIGTERM, &sa, NULL) == -1) {
           perror("sigaction");
           return EXIT_FAILURE;
       }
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
        unlink(SERVER_FIFO);
        return EXIT_FAILURE;
    }

    printf("Serveur en attente des messages...\n");
    fflush(stdout);

    message_t msg;
    struct pollfd pfd;

    pfd.fd = fd;
    pfd.events = POLLIN;

    while (!arret)
    {
        /* poll() avec délai : le serveur vérifie 'arret' au moins une
         * fois par seconde, même sans aucun message (évite de rester
         * bloqué dans read() si le signal arrive juste avant). */
        int r = poll(&pfd, 1, 1000);

        if (r == -1)
        {
            if (errno == EINTR)
                continue;

            perror("poll");
            break;
        }

        if (r == 0)
            continue;

        ssize_t n = read(fd, &msg, sizeof(message_t));

        if (n == -1)
        {
            if (errno == EINTR)
                continue;

            perror("read");
            break;
        }

        if (n == 0)
            continue;

        if (n != (ssize_t)sizeof(message_t))
        {
            printf("[ERREUR] Message incomplet.\n");
            continue;
        }

        traiter_message(msg);
        fflush(stdout);
    }

    /* Terminaison propre : prévenir les clients, libérer le FIFO. */
    printf("\nArret du serveur...\n");

    prevenir_clients_arret();

    if (close(fd) == -1)
        perror("close");

    if (unlink(SERVER_FIFO) == -1)
        perror("unlink");

    printf("Serveur arrete.\n");

return EXIT_SUCCESS;
}
