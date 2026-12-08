/*
 * TP2 - Vente de pieces detachees
 * Version simple : N=20, M=3, Nv=4, Np=5
 *
 * Compilation : gcc -Wall -Wextra tp2_simple.c -o tp2_simple
 * Execution  : ./tp2_simple
 */

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <sys/sem.h>

/* Parametres du TP */
#define N 20
#define M 3
#define NV 4
#define NP 5

/* Numeros des semaphores */
#define MUTEX 0
#define VIDE  1
#define PLEIN 2

/* Noms des vehicules et des pieces */
char *vehicules[NV] = {"Citadine", "Berline", "SUV", "Utilitaire"};
char *pieces[NP] = {"Moteur", "Pneu", "Phare", "Frein", "Batterie"};

/* Une commande envoyee dans la file de messages */
struct message {
    long type;
    int client;
    int vehicule;
    int piece;
};

/* Une livraison envoyee dans le tube */
struct livraison {
    int client;
    int vehicule;
    int piece;
};

/* Tampon partage Tv */
struct tampon {
    int tab[M];
    int entree;
    int sortie;
};

/* union necessaire pour semctl */
union semun {
    int val;
    struct semid_ds *buf;
    unsigned short *array;
};

/* Identifiants des mecanismes IPC */
int file_id, mem_id, sem_id;

/* Operation P : attendre / prendre une ressource */
void P(int numero)
{
    struct sembuf op;
    op.sem_num = numero;
    op.sem_op = -1;
    op.sem_flg = 0;
    semop(sem_id, &op, 1);
}

/* Operation V : liberer une ressource */
void V(int numero)
{
    struct sembuf op;
    op.sem_num = numero;
    op.sem_op = 1;
    op.sem_flg = 0;
    semop(sem_id, &op, 1);
}

/* Le fournisseur fabrique un vehicule et le met dans Tv */
void fournisseur(int v, struct tampon *tv, int tube_ecriture)
{
    int i;

    close(tube_ecriture); /* le fournisseur n'utilise pas le tube */

    printf("[Fournisseur] Je cherche un vehicule %s\n", vehicules[v]);

    /* Quelques tentatives */
    for (i = 1; i <= 3; i++) {
        printf("[Fournisseur] Tentative %d pour %s\n", i, vehicules[v]);
        sleep(1);
    }

    printf("[Fournisseur] %s trouve, depot dans Tv\n", vehicules[v]);

    /* Producteur : attendre une case libre */
    P(VIDE);

    /* Acces exclusif au tampon */
    P(MUTEX);
    tv->tab[tv->entree] = v;
    tv->entree = (tv->entree + 1) % M;
    V(MUTEX);

    /* Signaler qu'un vehicule est disponible */
    V(PLEIN);

    printf("[Fournisseur] %s depose dans Tv, fin.\n", vehicules[v]);

    shmdt(tv);
    exit(0);
}

/* Le magasinier recoit les commandes et distribue les pieces */
void magasinier(struct tampon *tv, int tube_lecture, int tube_ecriture)
{
    struct message msg;
    struct livraison liv;
    struct message commandes[N];

    int compteur[NV][NP] = {0};
    int nombre = 0;
    int servis = 0;
    int v, p, i;
    int fournisseurs[NV];
    int nb_fournisseurs = 0;

    close(tube_lecture); /* le magasinier ecrit dans le tube */

    printf("[Magasinier] Magasin ouvert, stock vide.\n");

    /* Recevoir les 20 commandes */
    while (nombre < N) {
        msgrcv(file_id, &msg, sizeof(msg) - sizeof(long), 1, 0);

        commandes[nombre] = msg;
        nombre++;

        v = msg.vehicule;
        p = msg.piece;
        compteur[v][p]++;

        printf("[Magasinier] Commande client %d : %s / %s\n",
               msg.client, vehicules[v], pieces[p]);

        /* Si les 5 pieces de ce vehicule sont commandees */
        if (compteur[v][0] == 1 &&
            compteur[v][1] == 1 &&
            compteur[v][2] == 1 &&
            compteur[v][3] == 1 &&
            compteur[v][4] == 1) {

            printf("[Magasinier] Les 5 pieces de %s sont demandees.\n",
                   vehicules[v]);
            printf("[Magasinier] Creation d'un fournisseur.\n");

            fournisseurs[nb_fournisseurs] = fork();

            if (fournisseurs[nb_fournisseurs] == 0) {
                fournisseur(v, tv, tube_ecriture);
            }

            nb_fournisseurs++;
        }
    }

    /* Recevoir les 4 vehicules depuis le tampon partage */
    for (i = 0; i < nb_fournisseurs; i++) {

        /* Attendre qu'un vehicule soit disponible */
        P(PLEIN);

        P(MUTEX);
        v = tv->tab[tv->sortie];
        tv->sortie = (tv->sortie + 1) % M;
        V(MUTEX);

        /* Une place du tampon est maintenant libre */
        V(VIDE);

        printf("[Magasinier] Vehicule %s recu. Distribution des pieces.\n",
               vehicules[v]);

        /* Parcourir les commandes dans leur ordre d'arrivee */
        for (int j = 0; j < N; j++) {
            if (commandes[j].vehicule == v) {
                liv.client = commandes[j].client;
                liv.vehicule = v;
                liv.piece = commandes[j].piece;

                write(tube_ecriture, &liv, sizeof(liv));

                printf("[Magasinier] Piece %s envoyee au client %d.\n",
                       pieces[liv.piece], liv.client);

                servis++;
            }
        }
    }

    /* Attendre la fin des fournisseurs */
    for (i = 0; i < nb_fournisseurs; i++) {
        wait(NULL);
    }

    close(tube_ecriture);
    shmdt(tv);

    printf("[Magasinier] %d commandes satisfaites. Fin.\n", servis);
    exit(0);
}

/* Le client cyclique represente les 20 clients */
void client(int tube_lecture, int tube_ecriture)
{
    struct message msg;
    struct livraison liv;
    FILE *f;
    int id, v, p;
    int recus = 0;

    close(tube_ecriture); /* le client lit dans le tube */

    f = fopen("Fich", "r");
    if (f == NULL) {
        perror("Fich");
        exit(1);
    }

    /* Lire Fich et envoyer les commandes dans Qcmd */
    while (fscanf(f, "%d %d %d", &id, &v, &p) == 3) {
        msg.type = 1;
        msg.client = id;
        msg.vehicule = v;
        msg.piece = p;

        msgsnd(file_id, &msg, sizeof(msg) - sizeof(long), 0);

        printf("[Client] Client %d commande %s / %s\n",
               id, vehicules[v], pieces[p]);

        usleep(100000); /* envoyer les commandes de temps a autre */
    }

    fclose(f);

    /* Recevoir les pieces dans le tube */
    while (recus < N) {
        if (read(tube_lecture, &liv, sizeof(liv)) != sizeof(liv))
            break;

        printf("[Client] Client %d : piece %s recue. Requete satisfaite.\n",
               liv.client, pieces[liv.piece]);

        recus++;
    }

    close(tube_lecture);
    printf("[Client] Fin : %d livraisons recues.\n", recus);
    exit(0);
}

/* Creer Fich : chaque couple vehicule/piece apparait une fois */
void creer_fichier(void)
{
    FILE *f;
    int v, p, id = 0;

    f = fopen("Fich", "w");
    if (f == NULL) {
        perror("Fich");
        exit(1);
    }

    for (v = 0; v < NV; v++) {
        for (p = 0; p < NP; p++) {
            fprintf(f, "%d %d %d\n", id, v, p);
            id++;
        }
    }

    fclose(f);
}

int main(void)
{
    struct tampon *tv;
    int tube[2];
    pid_t pid_magasinier, pid_client;
    union semun arg;

    /* Creer le fichier des 20 commandes */
    creer_fichier();

    /* Creer la file de messages */
    file_id = msgget(IPC_PRIVATE, IPC_CREAT | 0600);

    /* Creer la memoire partagee */
    mem_id = shmget(IPC_PRIVATE, sizeof(struct tampon), IPC_CREAT | 0600);
    tv = (struct tampon *)shmat(mem_id, NULL, 0);

    /* Initialiser le tampon */
    tv->entree = 0;
    tv->sortie = 0;

    /* Creer les 3 semaphores */
    sem_id = semget(IPC_PRIVATE, 3, IPC_CREAT | 0600);

    arg.val = 1;
    semctl(sem_id, MUTEX, SETVAL, arg);

    arg.val = M;
    semctl(sem_id, VIDE, SETVAL, arg);

    arg.val = 0;
    semctl(sem_id, PLEIN, SETVAL, arg);

    /* Creer le tube anonyme */
    pipe(tube);

    /* Creer le processus Magasinier */
    pid_magasinier = fork();

    if (pid_magasinier == 0) {
        magasinier(tv, tube[0], tube[1]);
    }

    /* Creer le processus Client */
    pid_client = fork();

    if (pid_client == 0) {
        client(tube[0], tube[1]);
    }

    /* Le processus principal ferme ses tubes */
    close(tube[0]);
    close(tube[1]);

    /* Attendre la fin du Client et du Magasinier */
    waitpid(pid_client, NULL, 0);
    waitpid(pid_magasinier, NULL, 0);

    /* Detruire les mecanismes IPC */
    shmdt(tv);
    msgctl(file_id, IPC_RMID, NULL);
    shmctl(mem_id, IPC_RMID, NULL);
    semctl(sem_id, 0, IPC_RMID);

    printf("[Systeme] Fin du programme.\n");

    return 0;
}
