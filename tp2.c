/*
 * TP2 - Vente de pieces detachees
 * Version corrigee a partir du code fourni
 * N = 20 clients, M = 3 cases dans Tv, Nv = 4 vehicules, Np = 5 pieces
 * Compilation : gcc -Wall -Wextra -std=c11 tp2_final.c -o tp2
 * Execution   : ./tp2
 */

#define _DEFAULT_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <sys/sem.h>

#define N 20
#define M 3
#define NV 4
#define NP 5

#define MUTEX 0 //the semaphore that protects access to the buffer
#define VIDE  1 //the semaphore that counts empty spaces
#define PLEIN 2 //the semaphore that counts available vehicles.

/* Les quatre types de vehicules et les cinq types de pieces. */
const char *vehicules[NV] = {"BMW", "Audi", "Mercedes-Benz", "Toyota"};
const char *pieces[NP] = {"Moteur", "Pneu", "Phare", "Frein", "Batterie"};

struct message { // the order sent in the message queue
    long type;
    int client;
    int vehicule;
    int piece;
};

struct livraison { // the delivery sent in the pipe
    int client;
    int vehicule;
    int piece;
};

/* Tampon partage circulaire contenant au maximum M vehicules. */
struct tampon { // here is the shared buffer that contains the vehicles
    int tab[M];
    int entree;
    int sortie;
};

//Why do we use a circular buffer cuz when the Magasinier removes a vehicle, the freed position can be reused by another Fournisseur. We don't need to shift all the other vehicles.

union semun { //initialize or control semaphores ,provides the appropriate argument format
    int val;
    struct semid_ds *buf;
    unsigned short *array;
};

int file_id = -1;
int mem_id = -1;
int sem_id = -1; // initialize the message queue, shared memory, and semaphore identifiers

/* P : attendre/prendre une ressource semaphore. */
void P(int numero)
{
    struct sembuf op; // operation structure for semaphore operations
    op.sem_num = (unsigned short)numero;
    op.sem_op = -1;
    op.sem_flg = 0;

    while (semop(sem_id, &op, 1) == -1) { 
        if (errno == EINTR)
            continue;
        perror("semop P");
        exit(EXIT_FAILURE);
    }
    //Client's pipe reading and Magasinier's message queue reception must be non-blocking, but the semaphore operations are allowed to wait when a resource is unavailable.
}

/* V : liberer une ressource semaphore. */
void V(int numero)
{
    struct sembuf op;
    op.sem_num = (unsigned short)numero;
    op.sem_op = 1;
    op.sem_flg = 0;

    while (semop(sem_id, &op, 1) == -1) {
        if (errno == EINTR)
            continue;
        perror("semop V");
        exit(EXIT_FAILURE);
    }
} //announce that one empty space has become available in the buffer.
//we prevent the Fournisseur from putting more vehicles into a full buffer

/* Ecrire une structure complete, meme si write() est partiel. */
void ecrire_tout(int fd, const void *donnees, size_t taille)
{
    const char *ptr = donnees;
    size_t total = 0;

    while (total < taille) {
        ssize_t n = write(fd, ptr + total, taille - total);
        if (n > 0) {
            total += (size_t)n;
        } else if (n == -1 && errno == EINTR) {
            continue;
        } else {
            perror("write tube");
            exit(EXIT_FAILURE);
        }
    }
}

/* Le fournisseur depose un vehicule complet dans le tampon partage Tv. */



void fournisseur(int v, struct tampon *tv, int tube_ecriture)
{
    close(tube_ecriture); /* Le fournisseur n'utilise pas le tube. lazem the mg howa li yb3t  */

    printf("[Fournisseur] Recherche du vehicule %s.\n", vehicules[v]); //The Fournisseur performs three attempts.
    for (int i = 1; i <= 3; i++) {
        printf("[Fournisseur] Tentative %d pour %s.\n", i, vehicules[v]);
        sleep(1);
    }

    printf("[Fournisseur] %s trouve, depot dans Tv.\n", vehicules[v]);

    P(VIDE);       /* Attendre une case libre dans Tv. */
    P(MUTEX);      /* Entrer en section critique. */

    tv->tab[tv->entree] = v; //We insert the vehicle index into the buffe
    tv->entree = (tv->entree + 1) % M;

    V(MUTEX);      /* Quitter la section critique. */
    V(PLEIN);      /* Signaler qu'un vehicule est disponible. */

    printf("[Fournisseur] %s depose dans Tv, fin.\n", vehicules[v]);
    shmdt(tv); //detach the shared memory segment from the process's address space
    fflush(stdout);
    _exit(EXIT_SUCCESS);//terminate the child process without calling exit handlers or flushing stdio buffers
}

/* Le magasinier recoit les commandes, lance les fournisseurs et livre les pieces. */
void magasinier(struct tampon *tv, int tube_lecture, int tube_ecriture)
{
    struct message msg;
    struct livraison liv;
    struct message commandes[N];
    int compteur[NV][NP] = {{0}};//counts how many times each part has been requested for each vehicle.
    pid_t fournisseurs[NV];
    int nombre = 0;
    int nb_fournisseurs = 0;
    int servis = 0;

    close(tube_lecture); /* Le magasinier ecrit dans le tube. */
    printf("[Magasinier] Magasin ouvert, stock vide.\n");

    /* Recevoir les N commandes sans bloquer lorsque Qcmd est vide. */
    while (nombre < N) {
        ssize_t n = msgrcv(file_id, &msg, sizeof(msg) - sizeof(long), 1, //to receive a message from a message queue
                           IPC_NOWAIT);//not block when the queue is empty.

        if (n == -1) {
            if (errno == ENOMSG) {
                usleep(100000); /* File vide : reessayer un peu plus tard. */
                continue;
            }
            if (errno == EINTR)
                continue;
            perror("msgrcv");
            exit(EXIT_FAILURE);
        }

//Checking and storing the received order

        if (msg.vehicule < 0 || msg.vehicule >= NV ||
            msg.piece < 0 || msg.piece >= NP ||
            msg.client < 0 || msg.client >= N) {
            fprintf(stderr, "[Magasinier] Commande invalide ignoree.\n");
            continue;
        }

        commandes[nombre] = msg;
        nombre++;
        compteur[msg.vehicule][msg.piece]++;

        printf("[Magasinier] Commande client %d : %s / %s\n",
               msg.client, vehicules[msg.vehicule], pieces[msg.piece]);


              // Deciding when to create a Fournisseur
        /* Un fournisseur est cree lorsque les cinq pieces du vehicule sont demandees. */
        if (compteur[msg.vehicule][0] == 1 &&
            compteur[msg.vehicule][1] == 1 &&
            compteur[msg.vehicule][2] == 1 &&
            compteur[msg.vehicule][3] == 1 &&
            compteur[msg.vehicule][4] == 1) {

            printf("[Magasinier] Les 5 pieces de %s sont demandees.\n",
                   vehicules[msg.vehicule]);

            pid_t pid = fork();
            if (pid == -1) {
                perror("fork fournisseur");
                exit(EXIT_FAILURE);
            }
            if (pid == 0) //we are in the newly created child
                fournisseur(msg.vehicule, tv, tube_ecriture);

            fournisseurs[nb_fournisseurs++] = pid;//stores the new Fournisseur's PID
        }
    }

    /* Recuperer chaque vehicule livre dans le tampon circulaire Tv. */
    for (int i = 0; i < nb_fournisseurs; i++) {
        int v;

        P(PLEIN);  /* Attendre qu'un vehicule soit disponible. */
        P(MUTEX);

        v = tv->tab[tv->sortie];//retrieve the vehicle index from the buffer
        tv->sortie = (tv->sortie + 1) % M;

        V(MUTEX);
        V(VIDE);   /* La case liberee peut etre reutilisee. */

        printf("[Magasinier] Vehicule %s recu. Distribution des pieces.\n", //display the vehicle received
               vehicules[v]);

        /* Parcourir les commandes dans leur ordre d'arrivee. */
        //distribute its requested parts to the corresponding clients.
        for (int j = 0; j < nombre; j++) {
            if (commandes[j].vehicule == v) {
                liv.client = commandes[j].client;
                liv.vehicule = v;
                liv.piece = commandes[j].piece;

                ecrire_tout(tube_ecriture, &liv, sizeof(liv));
                printf("[Magasinier] Piece %s envoyee au client %d.\n", //display the delivery and increment the number of satisfied orders
                       pieces[liv.piece], liv.client);
                servis++;
            }
        }
    }
//Waiting for Fournisseurs and finishing
    for (int i = 0; i < nb_fournisseurs; i++)
        waitpid(fournisseurs[i], NULL, 0); //he Magasinier waits for all its Fournisseur children

    close(tube_ecriture);
    shmdt(tv); //mag detaches from the shared memory segment.
    printf("[Magasinier] %d commandes satisfaites. Fin.\n", servis);
    fflush(stdout);
    _exit(EXIT_SUCCESS);
}

/* Le processus Client represente successivement les N clients. */





void client(int tube_lecture, int tube_ecriture)
{
    struct message msg;
    struct livraison liv;
    FILE *f;
    int id, v, p;
    int recus = 0;
    int flags;
    char *destination = (char *)&liv;
    size_t taille_lue = 0;

    close(tube_ecriture); /* Le client lit dans le tube. */

    /* Mettre le descripteur de lecture du tube en mode non bloquant. */
    flags = fcntl(tube_lecture, F_GETFL);
    if (flags == -1 || fcntl(tube_lecture, F_SETFL, flags | O_NONBLOCK) == -1) {
        perror("fcntl O_NONBLOCK");
        exit(EXIT_FAILURE);
    }

    f = fopen("Fich", "r");
    if (f == NULL) {
        perror("ouverture Fich");
        exit(EXIT_FAILURE);
    }

    /* Lire Fich et envoyer les commandes dans la file Qcmd. */
    while (fscanf(f, "%d %d %d", &id, &v, &p) == 3) {
        if (id < 0 || id >= N || v < 0 || v >= NV || p < 0 || p >= NP) {
            fprintf(stderr, "[Client] Ligne invalide dans Fich, ignoree.\n");
            continue;
        }

        msg.type = 1;
        msg.client = id;
        msg.vehicule = v;
        msg.piece = p;

        if (msgsnd(file_id, &msg, sizeof(msg) - sizeof(long), 0) == -1) {
            if (errno == EINTR)
                continue;
            perror("msgsnd");
            fclose(f);
            exit(EXIT_FAILURE);
        }

        printf("[Client] Client %d commande %s / %s\n",
               id, vehicules[v], pieces[p]);
        usleep(100000); /* Envoyer les commandes de temps a autre. */
    }
    fclose(f);

    /* Lire les livraisons sans bloquer si le tube est momentanement vide. */
    while (recus < N) {
        ssize_t n = read(tube_lecture, destination + taille_lue,
                         sizeof(liv) - taille_lue);

        if (n > 0) {
            taille_lue += (size_t)n;
            if (taille_lue == sizeof(liv)) {
                if (liv.client < 0 || liv.client >= N ||
                    liv.vehicule < 0 || liv.vehicule >= NV ||
                    liv.piece < 0 || liv.piece >= NP) {
                    fprintf(stderr, "[Client] Livraison invalide recue.\n");
                } else {
                    printf("[Client] Client %d : piece %s recue. Requete satisfaite.\n",
                           liv.client, pieces[liv.piece]);
                    recus++;
                }
                taille_lue = 0;
            }
        } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            usleep(100000); /* Aucun octet disponible : ne pas bloquer. */
        } else if (n == -1 && errno == EINTR) {
            continue;
        } else if (n == 0) {
            /* Tous les descripteurs d'ecriture sont fermes : fin du tube. */
            break;
        } else {
            perror("read tube");
            break;
        }
    }

    close(tube_lecture);
    printf("[Client] Fin : %d livraisons recues.\n", recus);
    fflush(stdout);
    _exit(EXIT_SUCCESS);
}

/* Creer Fich avec une commande pour chaque couple vehicule/piece. */
void creer_fichier(void)
{
    FILE *f = fopen("Fich", "w");
    int id = 0;

    if (f == NULL) {
        perror("creation Fich");
        exit(EXIT_FAILURE);
    }

    for (int v = 0; v < NV; v++) {
        for (int p = 0; p < NP; p++) {
            if (fprintf(f, "%d %d %d\n", id, v, p) < 0) {
                perror("ecriture Fich");
                fclose(f);
                exit(EXIT_FAILURE);
            }
            id++;
        }
    }

    if (fclose(f) == EOF) {
        perror("fermeture Fich");
        exit(EXIT_FAILURE);
    }
}










int main(void)
{
    struct tampon *tv;
    int tube[2];
    pid_t pid_magasinier, pid_client;
    union semun arg;

    creer_fichier();

    file_id = msgget(IPC_PRIVATE, IPC_CREAT | 0600); //creates a System V message queue or accesses an existing one.
    if (file_id == -1) {
        perror("msgget");
        exit(EXIT_FAILURE);
    }

    mem_id = shmget(IPC_PRIVATE, sizeof(struct tampon), IPC_CREAT | 0600);
    if (mem_id == -1) {
        perror("shmget");
        msgctl(file_id, IPC_RMID, NULL);
        exit(EXIT_FAILURE);
    }

    tv = (struct tampon *)shmat(mem_id, NULL, 0);
    if (tv == (void *)-1) {
        perror("shmat");
        msgctl(file_id, IPC_RMID, NULL);
        shmctl(mem_id, IPC_RMID, NULL);
        exit(EXIT_FAILURE);
    }
    tv->entree = 0;
    tv->sortie = 0;

    sem_id = semget(IPC_PRIVATE, 3, IPC_CREAT | 0600);
    if (sem_id == -1) {
        perror("semget");
        shmdt(tv);
        msgctl(file_id, IPC_RMID, NULL);
        shmctl(mem_id, IPC_RMID, NULL);
        exit(EXIT_FAILURE);
    }

    arg.val = 1;
    if (semctl(sem_id, MUTEX, SETVAL, arg) == -1) {
        perror("semctl MUTEX");
        exit(EXIT_FAILURE);
    }
    arg.val = M;
    if (semctl(sem_id, VIDE, SETVAL, arg) == -1) {
        perror("semctl VIDE");
        exit(EXIT_FAILURE);
    }
    arg.val = 0;
    if (semctl(sem_id, PLEIN, SETVAL, arg) == -1) {
        perror("semctl PLEIN");
        exit(EXIT_FAILURE);
    }

    if (pipe(tube) == -1) {
        perror("pipe");
        exit(EXIT_FAILURE);
    }

    pid_magasinier = fork();
    if (pid_magasinier == -1) {
        perror("fork magasinier");
        exit(EXIT_FAILURE);
    }
    if (pid_magasinier == 0)
        magasinier(tv, tube[0], tube[1]);

    pid_client = fork();
    if (pid_client == -1) {
        perror("fork client");
        exit(EXIT_FAILURE);
    }
    if (pid_client == 0)
        client(tube[0], tube[1]);

    /* Le processus pere n'utilise pas le tube. */
    close(tube[0]);
    close(tube[1]);

    waitpid(pid_client, NULL, 0);
    waitpid(pid_magasinier, NULL, 0);

    shmdt(tv);
    msgctl(file_id, IPC_RMID, NULL);
    shmctl(mem_id, IPC_RMID, NULL);
    semctl(sem_id, 0, IPC_RMID);

    printf("[Systeme] Fin du programme.\n");
    return EXIT_SUCCESS;
}
