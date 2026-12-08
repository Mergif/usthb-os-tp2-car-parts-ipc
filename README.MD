1. main() starts
2. Creates Fich with 20 orders
3. Creates the message queue Qcmd
4. Creates shared memory Tv
5. Creates and initializes the three semaphores
6. Creates the anonymous pipe
7. Uses fork() to create the Magasinier
8. Uses fork() to create the Client
9. Client reads Fich and sends 20 orders into Qcmd
10. Magasinier receives the orders and counts the requested parts
11. Magasinier creates four Fournisseurs
12. Each Fournisseur supplies one complete vehicle into Tv
13. Magasinier removes the vehicles and sends the requested deliveries through the pipe
14. Client reads the deliveries without blocking when the pipe is temporarily empty
15. Magasinier waits for Fournisseurs; parent waits for Client and Magasinier
16. Parent removes the IPC resources and finishes