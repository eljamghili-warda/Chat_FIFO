/*
 * client.c — Client de chat par tubes nommés (FIFO)
 * Mini-projet Sujet 6 — Partie : Douae El Heddaji
 *
 * Usage : ./client <pseudo>
 *
 * Fonctionnement :
 *   1. Le client crée son FIFO privé /tmp/chat_<pid> avec mkfifo().
 *   2. Il ouvre le FIFO public du serveur et envoie MSG_CONNECT.
 *   3. Il se divise en deux processus avec fork() :
 *        - le FILS lit le FIFO privé et affiche les messages reçus ;
 *        - le PÈRE lit le clavier et envoie les messages au serveur.
 *   4. À la fin (/quit, Ctrl+C, Ctrl+D ou arrêt du serveur), le père
 *      envoie MSG_DISCONNECT, arrête le fils, ferme les descripteurs
 *      et supprime le FIFO privé avec unlink().
 *
 * Commandes :
 *   <texte>               message public (MSG_PUBLIC)
 *   /msg <pseudo> <texte> message privé (MSG_PRIVATE)
 *   /list                 liste des connectés (MSG_LIST)
 *   /help                 aide
 *   /quit                 quitter (MSG_DISCONNECT)
 *
 * Conventions attendues côté serveur (messages serveur -> client) :
 *   MSG_PUBLIC     message public d'un autre client  (pseudo = expéditeur)
 *   MSG_PRIVATE    message privé reçu                (pseudo = expéditeur)
 *   MSG_RESPONSE   réponse/info du serveur : liste, arrivée, départ, erreur
 *   MSG_DISCONNECT le serveur met fin à la connexion (pseudo refusé,
 *                  serveur plein ou arrêt du serveur) ; texte = raison
 */

#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common.h"

#define PATH_LEN 64

/* ------------------------------------------------------------------ */
/* État global (utilisé par le nettoyage et les gestionnaires)         */
/* ------------------------------------------------------------------ */
static char  g_fifo_path[PATH_LEN];   /* chemin du FIFO privé           */
static char  g_pseudo[MAX_PSEUDO];    /* pseudo de l'utilisateur        */
static int   g_fd_server = -1;        /* FIFO public, ouvert en écriture */
static pid_t g_child = -1;            /* PID du processus lecteur        */

/* Positionnés par les gestionnaires de signaux (père uniquement). */
static volatile sig_atomic_t g_stop = 0;         /* il faut quitter         */
static volatile sig_atomic_t g_server_gone = 0;  /* serveur arrêté/refus    */

static void on_sigint(int sig)  { (void)sig; g_stop = 1; }
static void on_sigusr1(int sig) { (void)sig; g_server_gone = 1; g_stop = 1; }

/* ------------------------------------------------------------------ */
/* Entrées/sorties robustes                                            */
/* ------------------------------------------------------------------ */

/* Envoie un message complet. Réessaie si un signal interrompt write().
 * sizeof(message_t) < PIPE_BUF (4096 octets sous Linux) : l'écriture
 * est atomique, deux clients ne peuvent pas mélanger leurs messages. */
static int write_msg(int fd, const message_t *m)
{
    ssize_t n;
    do {
        n = write(fd, m, sizeof(*m));
    } while (n < 0 && errno == EINTR);

    if (n < 0)
        return -1;
    return (n == (ssize_t)sizeof(*m)) ? 0 : -1;
}

/* Lit un message complet.
 * Retour : 1 = message lu, 0 = plus aucun écrivain (EOF), -1 = erreur. */
static int read_msg(int fd, message_t *m)
{
    size_t got = 0;
    while (got < sizeof(*m)) {
        ssize_t n = read(fd, (char *)m + got, sizeof(*m) - got);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0)
            return 0;
        got += (size_t)n;
    }
    return 1;
}

/* Prépare un message avec l'identité du client. */
static void init_msg(message_t *m, message_type_t type)
{
    memset(m, 0, sizeof(*m));
    m->type = type;
    m->pid  = getpid();
    strncpy(m->pseudo, g_pseudo, MAX_PSEUDO - 1);
}

/* Le serveur est-il toujours là ?
 * open() en O_NONBLOCK échoue avec ENXIO si personne ne lit le FIFO
 * public, et avec ENOENT s'il a été supprimé par unlink(). */
static int server_alive(void)
{
    int fd = open(SERVER_FIFO, O_WRONLY | O_NONBLOCK);
    if (fd < 0)
        return 0;
    close(fd);
    return 1;
}

/* ------------------------------------------------------------------ */
/* Processus FILS : réception et affichage                             */
/* ------------------------------------------------------------------ */
static void receiver_loop(int fd_read)
{
    message_t m;
    struct pollfd pfd;
    int r, fd_keep;

    /* Le Ctrl+C est géré par le père : le fils l'ignore pour ne pas
     * mourir avant que le père ait envoyé MSG_DISCONNECT. */
    signal(SIGINT, SIG_IGN);

    /* Le serveur ouvre notre FIFO, écrit UN message, puis le referme.
     * Sans écrivain, read() renverrait "fin de fichier" entre deux
     * messages. On garde donc nous-mêmes une extrémité en écriture
     * (fd_keep) : le FIFO a toujours un lecteur ET un écrivain, read()
     * attend simplement le message suivant et aucun message n'est perdu. */
    fd_keep = open(g_fifo_path, O_WRONLY);
    if (fd_keep < 0) {
        perror("client (ouverture FIFO privé en écriture)");
        close(fd_read);
        kill(getppid(), SIGUSR1);
        _exit(EXIT_FAILURE);
    }

    pfd.fd = fd_read;
    pfd.events = POLLIN;

    for (;;) {
        /* On attend un message au plus 1 seconde. Sans message, on
         * vérifie que le serveur est toujours lancé : s'il s'est arrêté,
         * l'utilisateur est prévenu même s'il ne tape rien. */
        r = poll(&pfd, 1, 1000);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("client (poll)");
            break;
        }
        if (r == 0) {
            if (!server_alive()) {
                printf("* Le serveur s'est arrêté. Déconnexion.\n");
                fflush(stdout);
                break;
            }
            continue;
        }

        r = read_msg(fd_read, &m);
        if (r <= 0) {
            if (r < 0)
                perror("client (lecture FIFO privé)");
            break;
        }

        /* Sécurité : on force la fin des chaînes reçues. */
        m.pseudo[MAX_PSEUDO - 1] = '\0';
        m.destinataire[MAX_PSEUDO - 1] = '\0';
        m.texte[MAX_TEXT - 1] = '\0';

        switch (m.type) {
        case MSG_PUBLIC:
            printf("[%s] %s\n", m.pseudo, m.texte);
            break;
        case MSG_PRIVATE:
            printf("[privé de %s] %s\n", m.pseudo, m.texte);
            break;
        case MSG_RESPONSE:
            printf("* %s\n", m.texte);
            break;
        case MSG_DISCONNECT:
            /* Le serveur met fin à notre connexion. */
            if (m.texte[0] != '\0')
                printf("* Déconnecté par le serveur : %s\n", m.texte);
            else
                printf("* Déconnecté par le serveur.\n");
            fflush(stdout);
            close(fd_keep);
            close(fd_read);
            kill(getppid(), SIGUSR1);
            _exit(EXIT_SUCCESS);
        default:
            /* Type inattendu : ignoré. */
            break;
        }
        fflush(stdout);
    }

    close(fd_keep);
    close(fd_read);
    kill(getppid(), SIGUSR1);   /* le père doit aussi s'arrêter */
    _exit(EXIT_SUCCESS);
}

/* ------------------------------------------------------------------ */
/* Processus PÈRE : lecture du clavier et envoi                        */
/* ------------------------------------------------------------------ */
static void print_help(void)
{
    printf("Commandes :\n"
           "  <texte>               message à tout le monde\n"
           "  /msg <pseudo> <texte> message privé\n"
           "  /list                 liste des connectés\n"
           "  /help                 cette aide\n"
           "  /quit                 quitter\n");
    fflush(stdout);
}

/* Traite une ligne tapée. Retourne 0 pour continuer, 1 pour quitter. */
static int handle_line(char *line)
{
    message_t m;

    line[strcspn(line, "\n")] = '\0';   /* retire le retour à la ligne */
    if (line[0] == '\0')
        return 0;

    if (strcmp(line, "/quit") == 0)
        return 1;

    if (strcmp(line, "/help") == 0) {
        print_help();
        return 0;
    }

    if (strcmp(line, "/list") == 0) {
        init_msg(&m, MSG_LIST);
    } else if (strncmp(line, "/msg ", 5) == 0) {
        /* /msg <pseudo> <texte> */
        char *dest = line + 5;
        char *text = strchr(dest, ' ');
        if (text == NULL || text[1] == '\0') {
            printf("Usage : /msg <pseudo> <texte>\n");
            return 0;
        }
        *text++ = '\0';
        if (strcmp(dest, g_pseudo) == 0) {
            printf("Vous ne pouvez pas vous envoyer un message privé.\n");
            return 0;
        }
        init_msg(&m, MSG_PRIVATE);
        strncpy(m.destinataire, dest, MAX_PSEUDO - 1);
        strncpy(m.texte, text, MAX_TEXT - 1);
    } else if (line[0] == '/') {
        printf("Commande inconnue. Tapez /help.\n");
        return 0;
    } else {
        init_msg(&m, MSG_PUBLIC);
        strncpy(m.texte, line, MAX_TEXT - 1);
        if (strlen(line) >= MAX_TEXT)
            printf("(message tronqué à %d caractères)\n", MAX_TEXT - 1);
    }

    if (write_msg(g_fd_server, &m) < 0) {
        if (errno == EPIPE)
            printf("* Le serveur ne répond plus.\n");
        else
            perror("client (envoi au serveur)");
        g_server_gone = 1;
        return 1;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* Nettoyage                                                           */
/* ------------------------------------------------------------------ */
static void cleanup(void)
{
    /* 1. Prévenir le serveur (inutile s'il s'est déjà arrêté). */
    if (g_fd_server >= 0 && !g_server_gone) {
        message_t m;
        init_msg(&m, MSG_DISCONNECT);
        if (write_msg(g_fd_server, &m) < 0 && errno != EPIPE)
            perror("client (envoi DISCONNECT)");
    }

    /* 2. Arrêter et attendre le fils (pas de processus zombie). */
    if (g_child > 0) {
        kill(g_child, SIGTERM);
        while (waitpid(g_child, NULL, 0) < 0 && errno == EINTR)
            ;
        g_child = -1;
    }

    /* 3. Fermer le FIFO public. */
    if (g_fd_server >= 0) {
        if (close(g_fd_server) < 0)
            perror("client (close FIFO public)");
        g_fd_server = -1;
    }

    /* 4. Supprimer le FIFO privé. */
    if (g_fifo_path[0] != '\0') {
        if (unlink(g_fifo_path) < 0 && errno != ENOENT)
            perror("client (unlink FIFO privé)");
        g_fifo_path[0] = '\0';
    }
}

/* Gestionnaire SANS SA_RESTART : fgets() est interrompu par Ctrl+C ou
 * SIGUSR1, ce qui permet à la boucle principale de s'arrêter. */
static int install_handler(int sig, void (*fn)(int))
{
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = fn;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    return sigaction(sig, &sa, NULL);
}

/* Retire O_NONBLOCK d'un descripteur. */
static int set_blocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0)
        return -1;
    return fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
}

/* ------------------------------------------------------------------ */
int main(int argc, char *argv[])
{
    int fd_read = -1;
    message_t m;
    char line[MAX_TEXT + MAX_PSEUDO + 16];

    /* --- 0. Vérification des arguments -------------------------------- */
    if (argc != 2 || argv[1][0] == '\0' || strchr(argv[1], ' ') != NULL) {
        fprintf(stderr, "Usage : %s <pseudo>   (sans espace)\n", argv[0]);
        return EXIT_FAILURE;
    }
    if (strlen(argv[1]) >= MAX_PSEUDO) {
        fprintf(stderr, "Pseudo trop long (max %d caractères)\n", MAX_PSEUDO - 1);
        return EXIT_FAILURE;
    }
    strncpy(g_pseudo, argv[1], MAX_PSEUDO - 1);

    /* Écrire dans un FIFO sans lecteur enverrait SIGPIPE et tuerait le
     * client : on l'ignore pour recevoir EPIPE et réagir proprement. */
    signal(SIGPIPE, SIG_IGN);
    if (install_handler(SIGINT, on_sigint) < 0 ||
        install_handler(SIGUSR1, on_sigusr1) < 0) {
        perror("sigaction");
        return EXIT_FAILURE;
    }

    /* --- 1. Création du FIFO privé ------------------------------------ */
    snprintf(g_fifo_path, sizeof(g_fifo_path), CLIENT_FIFO_FORMAT, (int)getpid());
    if (mkfifo(g_fifo_path, 0600) < 0) {
        if (errno != EEXIST) {
            perror("mkfifo (FIFO privé)");
            g_fifo_path[0] = '\0';
            return EXIT_FAILURE;
        }
        /* Reste d'un ancien client ayant eu le même PID : on le recrée. */
        unlink(g_fifo_path);
        if (mkfifo(g_fifo_path, 0600) < 0) {
            perror("mkfifo (FIFO privé)");
            g_fifo_path[0] = '\0';
            return EXIT_FAILURE;
        }
    }

    /* --- 2. Ouverture du FIFO privé en lecture -------------------------
     * Un open() bloquant en lecture attendrait que le serveur ouvre le
     * FIFO en écriture, alors que le serveur attend notre MSG_CONNECT :
     * interblocage. On l'ouvre donc en O_NONBLOCK (retour immédiat) AVANT
     * d'envoyer MSG_CONNECT, puis on repasse en mode bloquant. */
    fd_read = open(g_fifo_path, O_RDONLY | O_NONBLOCK);
    if (fd_read < 0 || set_blocking(fd_read) < 0) {
        perror("open (FIFO privé)");
        if (fd_read >= 0) close(fd_read);
        cleanup();
        return EXIT_FAILURE;
    }

    /* --- 3. Ouverture du FIFO public du serveur ------------------------
     * En O_NONBLOCK, open() échoue tout de suite (ENXIO/ENOENT) si le
     * serveur n'est pas lancé, au lieu de bloquer indéfiniment. */
    g_fd_server = open(SERVER_FIFO, O_WRONLY | O_NONBLOCK);
    if (g_fd_server < 0) {
        if (errno == ENOENT || errno == ENXIO)
            fprintf(stderr, "Serveur introuvable : lancez d'abord ./server\n");
        else
            perror("open (FIFO public)");
        close(fd_read);
        cleanup();
        return EXIT_FAILURE;
    }
    if (set_blocking(g_fd_server) < 0) {
        perror("fcntl");
        close(fd_read);
        cleanup();
        return EXIT_FAILURE;
    }

    /* --- 4. Connexion -------------------------------------------------- */
    init_msg(&m, MSG_CONNECT);
    if (write_msg(g_fd_server, &m) < 0) {
        perror("client (envoi CONNECT)");
        close(fd_read);
        cleanup();
        return EXIT_FAILURE;
    }

    printf("Connexion au serveur en tant que \"%s\". Tapez /help pour l'aide.\n", g_pseudo);

    /* --- 5. Séparation lecture / écriture ------------------------------ */
    fflush(stdout);   /* vide le tampon AVANT fork() pour ne rien afficher deux fois */
    g_child = fork();
    if (g_child < 0) {
        perror("fork");
        close(fd_read);
        cleanup();
        return EXIT_FAILURE;
    }

    if (g_child == 0) {
        /* FILS : il n'écrit jamais au serveur → on ferme ce descripteur. */
        close(g_fd_server);
        receiver_loop(fd_read);   /* ne revient jamais */
    }

    /* PÈRE : il ne lit pas le FIFO privé → on ferme ce descripteur. */
    close(fd_read);

    while (!g_stop) {
        if (fgets(line, sizeof(line), stdin) == NULL) {
            if (errno == EINTR && !g_stop) {   /* signal sans importance */
                clearerr(stdin);
                continue;
            }
            break;                              /* Ctrl+D ou arrêt demandé */
        }
        /* Ligne trop longue pour le tampon : on jette la fin. */
        if (strchr(line, '\n') == NULL && !feof(stdin)) {
            int c;
            while ((c = getchar()) != '\n' && c != EOF)
                ;
        }
        if (handle_line(line))
            break;
    }

    cleanup();
    printf("Déconnecté.\n");
    return EXIT_SUCCESS;
}
