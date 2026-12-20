
#include "common.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <signal.h>

/* Variables globales */
pid_t pid_serveur;
int fd_serveur = -1;
int fd_prive = -1;
pid_t pid_client;

/* Nettoyage du client */
void nettoyer(void)
{
    if (fd_serveur != -1)
        close(fd_serveur);

    if (fd_prive != -1)
        close(fd_prive);

    char chemin[64];

    snprintf(chemin, sizeof(chemin),
             CLIENT_FIFO_FORMAT, (int)pid_client);

    unlink(chemin);
}

/* Processus de reception */
void recevoir_messages(void)
{
    message_t msg;

    while (1)
    {
        ssize_t n = read(fd_prive, &msg, sizeof(msg));

        if (n == sizeof(msg))
        {
            printf("\n[%s] %s\n", msg.pseudo, msg.texte);
            printf("> ");
            fflush(stdout);
        }
        else if (n == -1)
        {
            perror("read FIFO prive");
            break;
        }
    }
}

/* Processus principal : envoi */
void envoyer_messages(char pseudo[MAX_PSEUDO])
{
    message_t msg;
    char ligne[MAX_TEXT];
    while (1)
    {
        printf("> ");
        fflush(stdout);

        if (fgets(ligne, sizeof(ligne), stdin) == NULL)
        {
            strcpy(ligne, "/quit");
        }

        ligne[strcspn(ligne, "\n")] = '\0';

        memset(&msg, 0, sizeof(msg));

        msg.pid = pid_client;
        strncpy(msg.pseudo, pseudo, MAX_PSEUDO - 1);

        /* Commande /quit */
        if (strcmp(ligne, "/quit") == 0)
        {
            msg.type = MSG_DISCONNECT;

            write(fd_serveur, &msg, sizeof(msg));
            break;
        }

        /* Commande /list */
        else if (strcmp(ligne, "/list") == 0)
        {
            msg.type = MSG_LIST;
        }

        /* Commande /msg */
        else if (strncmp(ligne, "/msg ", 5) == 0)
        {
            char *destination = ligne + 5;
            char *texte = strchr(destination, ' ');

            if (texte == NULL)
            {
                printf("Utilisation : /msg pseudo message\n");
                continue;
            }

            *texte = '\0';
            texte++;

            if (destination[0] == '\0' || texte[0] == '\0')
            {
                printf("Destinataire ou message invalide.\n");
                continue;
            }

            msg.type = MSG_PRIVATE;

            strncpy(msg.destinataire, destination,
                    MAX_PSEUDO - 1);

            strncpy(msg.texte, texte, MAX_TEXT - 1);
        }

        /* Message public */
        else
        {
            if (ligne[0] == '\0')
                continue;

            msg.type = MSG_PUBLIC;

            strncpy(msg.texte, ligne, MAX_TEXT - 1);
        }

        if (write(fd_serveur, &msg, sizeof(msg)) == -1)
        {
            perror("write FIFO serveur");
            break;
        }
    }
}

/* Programme principal */
int main(void)
{
    message_t msg;

    pid_client = getpid();

    char chemin[64];

    snprintf(chemin, sizeof(chemin),
             CLIENT_FIFO_FORMAT, (int)pid_client);

    printf("Demarrage du client...\n");

    /* 1. Creer le FIFO prive */
    if (mkfifo(chemin, 0666) == -1)
    {
        perror("mkfifo");
        return EXIT_FAILURE;
    }

    printf("FIFO prive cree : %s\n", chemin);

    /* 2. Ouvrir le FIFO prive */
    fd_prive = open(chemin, O_RDWR);

    if (fd_prive == -1)
    {
        perror("open FIFO prive");
        unlink(chemin);
        return EXIT_FAILURE;
    }

    /* 3. Ouvrir le FIFO public */
    fd_serveur = open(SERVER_FIFO, O_WRONLY);

    if (fd_serveur == -1)
    {
        perror("open FIFO serveur");
        nettoyer();
        return EXIT_FAILURE;
    }

    /* 4. Demande de connexion */
    memset(&msg, 0, sizeof(msg));

    msg.type = MSG_CONNECT;
    msg.pid = pid_client;

    printf("Votre pseudo : ");
    fflush(stdout);

    char pseudo[MAX_PSEUDO];

    if (fgets(pseudo, sizeof(pseudo), stdin) == NULL)
    {
        nettoyer();
        return EXIT_FAILURE;
    }

    pseudo[strcspn(pseudo, "\n")] = '\0';

    if (pseudo[0] == '\0')
    {
        printf("Pseudo invalide.\n");
        nettoyer();
        return EXIT_FAILURE;
    }

    strncpy(msg.pseudo, pseudo, MAX_PSEUDO - 1);

    if (write(fd_serveur, &msg, sizeof(msg)) != sizeof(msg))
    {
        perror("Envoi connexion");
        nettoyer();
        return EXIT_FAILURE;
    }

    printf("\nConnexion demandee au serveur.\n");
    printf("Commandes : /list, /msg pseudo message, /quit\n\n");

    /* 5. Creer le processus de reception */
    pid_t fils = fork();

    if (fils == -1)
    {
        perror("fork");
        nettoyer();
        return EXIT_FAILURE;
    }

    if (fils == 0)
    {
        /* Processus fils : reception */
        recevoir_messages();

        _exit(EXIT_FAILURE);
    }
    else
    {
        /* Processus pere : envoi */
envoyer_messages(pseudo);
        /* 6. Terminer le processus fils */
        kill(fils, SIGTERM);
        waitpid(fils, NULL, 0);

        /* 7. Nettoyage */
        nettoyer();

        printf("\nDeconnexion du client.\n");
    }

    return EXIT_SUCCESS;
}
