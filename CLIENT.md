# Client — Douae El Heddaji

## Compiler et lancer

```bash
make
./server          # terminal 1
./client alice    # terminal 2
./client bob      # terminal 3
```

## Commandes

| Commande | Effet |
|---|---|
| `<texte>` | message public (`MSG_PUBLIC`) |
| `/msg <pseudo> <texte>` | message privé (`MSG_PRIVATE`) |
| `/list` | liste des connectés (`MSG_LIST`) |
| `/help` | aide |
| `/quit` | quitter (`MSG_DISCONNECT`) ; Ctrl+C et Ctrl+D quittent aussi proprement |

## Fonctionnement

1. Le client crée son FIFO privé `/tmp/chat_<pid>` (`CLIENT_FIFO_FORMAT`) avec `mkfifo()`.
2. Il ouvre ce FIFO en lecture avec `O_NONBLOCK` **avant** d'envoyer `MSG_CONNECT`. Ainsi le client ne se bloque pas en attendant un écrivain.
3. Il ouvre le FIFO public `/tmp/chat_server` avec `O_NONBLOCK`. Si le serveur n'est pas lancé, `open()` échoue tout de suite (`ENXIO`/`ENOENT`) au lieu de bloquer.
4. Il envoie `MSG_CONNECT`, puis appelle `fork()` :
   - le **fils** lit le FIFO privé et affiche les messages ;
   - le **père** lit le clavier et envoie les messages au serveur.
5. À la sortie, le père envoie `MSG_DISCONNECT` et arrête le fils, puis l'attend avec `waitpid()`. Il ferme ensuite les descripteurs avec `close()` et supprime le FIFO privé avec `unlink()`.

### Points importants

- **Aucun message perdu.** Le serveur ouvre le FIFO du client, écrit un message, puis le referme. Le fils garde donc lui-même une extrémité du FIFO ouverte en écriture. Le FIFO a ainsi toujours un lecteur : l'`open()` du serveur réussit toujours, et `read()` attend le message suivant au lieu de renvoyer « fin de fichier ».
- **Arrêt du serveur détecté.** Le fils vérifie chaque seconde que le serveur existe encore. S'il s'est arrêté, le client affiche un message et quitte, même si l'utilisateur ne tape rien.
- `SIGPIPE` est ignoré : si le serveur disparaît, `write()` renvoie `EPIPE` au lieu de tuer le client.
- `sizeof(message_t)` est inférieur à `PIPE_BUF` : chaque `write()` est atomique.
- La valeur de retour de chaque appel système est vérifiée.

## Messages serveur → client

| Type | Affichage |
|---|---|
| `MSG_PUBLIC` | `[pseudo] texte` |
| `MSG_PRIVATE` | `[privé de pseudo] texte` |
| `MSG_RESPONSE` | `* texte` (liste, informations, erreurs) |
| `MSG_DISCONNECT` | `* Déconnecté par le serveur : texte`, puis le client quitte |

## Tests avec `server.c`

| Test | Résultat |
|---|---|
| 3 clients en même temps, messages publics | reçus par les autres clients |
| 4 messages envoyés à la suite | tous reçus, dans l'ordre |
| `/msg` vers un utilisateur existant | reçu seulement par le destinataire |
| `/list` | liste correcte |
| `/quit`, Ctrl+C, Ctrl+D | déconnexion signalée au serveur, FIFO supprimé |
| Arrêt du serveur (Ctrl+C) | clients prévenus et terminés |
| Client lancé sans serveur | message d'erreur, aucun FIFO laissé |
