/*  Christian Moons G00976552
    CS 455
    Project Assignment 2
*/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

//Create tracking variables
int roundNumber = 0;
int changedThisCycle = 0;
int lastRoundChanged = 0;
int finishedChanges = 0;

//Create the 5x5 2d array to read links into
int nodeList[5][5];

//Create thread addresses to use and reference
pthread_t nodeA;
pthread_t nodeB;
pthread_t nodeC;
pthread_t nodeD;
pthread_t nodeE;

//Create semaphores to signal each thread completed for the round
sem_t *semA;
sem_t *semB;
sem_t *semC;
sem_t *semD;
sem_t *semE;

//Create socket addresses;
struct sockaddr_in nodeASocket;
struct sockaddr_in nodeBSocket;
struct sockaddr_in nodeCSocket;
struct sockaddr_in nodeDSocket;
struct sockaddr_in nodeESocket;


//Function to print out a single list of links from a node
void printNodeLinks(int *nodeLinks) {
    printf("[%d, %d, %d, %d, %d]", nodeLinks[0], nodeLinks[1], nodeLinks[2], nodeLinks[3], nodeLinks[4]);
}

//Function to compare two nodeLinks to see if they are the same
int compareLinks(int *newLinks, int *oldLinks) {
    int same = 1;
    for(int i = 0; i < 5; i++) {
        if(newLinks[i] != oldLinks[i])
            same = 0;
    }
    return same;
}

//Create the sockets only for reading, these will be the "mailboxes" for each node
int createSockets(struct sockaddr_in nodeSocket, int myNodeNumber) {
    int socketFD = socket(AF_INET, SOCK_DGRAM, 0);

    //Set port equal to 8080 + the node number
    nodeSocket.sin_port = htons(8080 + myNodeNumber);
    nodeSocket.sin_family = AF_INET;
    nodeSocket.sin_addr.s_addr = INADDR_ANY;

    bind(socketFD, (struct sockaddr*)&nodeSocket, sizeof(nodeSocket));
    listen(socketFD, 4);
    return socketFD;
}

//Run the threads
void* distanceVectorOps(void* arg) {
    int *neighborLinks = (int*) arg;
    int myNodeNumber, mySocketFD, senderNode, neighborCount = 0;
    int senderLinks[5];

    //Initialize my links to be updated, not including self, that gets done later
    int lastLinks[] = {999, 999, 999, 999, 999};
    int myLinks[] = {999, 999, 999, 999, 999};
    for(int i = 0; i < 5; i++){
        if(neighborLinks[i] != 0) {
            myLinks[i] = neighborLinks[i];
            neighborCount++;
        }
    }
    
    //Set node number
    //Afterwards, create sockets for each thread, only the thread the socket belongs to can read from it.
    //Creation is done in turn, so we can know when we're all done
    if(pthread_equal(nodeA, pthread_self())) {
        myNodeNumber = 0;
        //A doesn't wait before E posts, so A goes first, then it waits until E is done
        mySocketFD = createSockets(nodeASocket, myNodeNumber);
        sem_post(semB);
        sem_wait(semA);
    }
    if(pthread_equal(nodeB, pthread_self())) {
        myNodeNumber = 1;
        sem_wait(semB);
        mySocketFD = createSockets(nodeBSocket, myNodeNumber);
        sem_post(semC);
    }
    if(pthread_equal(nodeC, pthread_self())) {
        myNodeNumber = 2;
        sem_wait(semC);
        mySocketFD = createSockets(nodeCSocket, myNodeNumber);
        sem_post(semD);
    }
    if(pthread_equal(nodeD, pthread_self())){
        myNodeNumber = 3;
        sem_wait(semD);
        mySocketFD = createSockets(nodeDSocket, myNodeNumber);
        sem_post(semE);
    }
    if(pthread_equal(nodeE, pthread_self())){
        myNodeNumber = 4;
        sem_wait(semE);
        mySocketFD = createSockets(nodeESocket, myNodeNumber);
        sem_post(semA);
    }

    //Set node weight to self
    myLinks[myNodeNumber] = 0;

    //After all sockets are made and listening, then connect each based on neighbors
    int toNodeAFD;
    int toNodeBFD;
    int toNodeCFD;
    int toNodeDFD;
    int toNodeEFD;
    for(int i = 0; i < 5; i++){
        if(neighborLinks[i] != 0) {
            switch(i) {
                case 0:
                    toNodeAFD = socket(AF_INET, SOCK_DGRAM, 0);
                    struct sockaddr_in toNodeASocket;
                    //Set port equal to 8080 + the node number
                    toNodeASocket.sin_port = htons(8080 + i);
                    toNodeASocket.sin_family = AF_INET;
                    toNodeASocket.sin_addr.s_addr = INADDR_ANY;

                    connect(toNodeAFD, (struct sockaddr*)&toNodeASocket, sizeof(toNodeASocket));
                    break;
                case 1:
                    toNodeBFD = socket(AF_INET, SOCK_DGRAM, 0);
                    struct sockaddr_in toNodeBSocket;
                    //Set port equal to 8080 + the node number
                    toNodeBSocket.sin_port = htons(8080 + i);
                    toNodeBSocket.sin_family = AF_INET;
                    toNodeBSocket.sin_addr.s_addr = INADDR_ANY;

                    connect(toNodeBFD, (struct sockaddr*)&toNodeBSocket, sizeof(toNodeBSocket));
                    break;
                case 2:
                    toNodeCFD = socket(AF_INET, SOCK_DGRAM, 0);
                    struct sockaddr_in toNodeCSocket;
                    //Set port equal to 8080 + the node number
                    toNodeCSocket.sin_port = htons(8080 + i);
                    toNodeCSocket.sin_family = AF_INET;
                    toNodeCSocket.sin_addr.s_addr = INADDR_ANY;

                    connect(toNodeCFD, (struct sockaddr*)&toNodeCSocket, sizeof(toNodeCSocket));
                    break;
                case 3:
                    toNodeDFD = socket(AF_INET, SOCK_DGRAM, 0);
                    struct sockaddr_in toNodeDSocket;
                    //Set port equal to 8080 + the node number
                    toNodeDSocket.sin_port = htons(8080 + i);
                    toNodeDSocket.sin_family = AF_INET;
                    toNodeDSocket.sin_addr.s_addr = INADDR_ANY;

                    connect(toNodeDFD, (struct sockaddr*)&toNodeDSocket, sizeof(toNodeDSocket));
                    break;
                case 4:
                    toNodeEFD = socket(AF_INET, SOCK_DGRAM, 0);
                    struct sockaddr_in toNodeESocket;
                    //Set port equal to 8080 + the node number
                    toNodeESocket.sin_port = htons(8080 + i);
                    toNodeESocket.sin_family = AF_INET;
                    toNodeESocket.sin_addr.s_addr = INADDR_ANY;

                    connect(toNodeEFD, (struct sockaddr*)&toNodeESocket, sizeof(toNodeESocket));
                    break;
                default:
                    break;
            }
        }
    }

    //Have the nodes now accept connections to their mailbox from their neighbors
    socklen_t addrlen;
    for(int i = 0; i < neighborCount; i++) {
        switch(myNodeNumber) {
            case 0:
                addrlen = sizeof(nodeASocket);
                accept(mySocketFD, (struct sockaddr*)&nodeASocket, &addrlen);
                break;
            case 1:
                addrlen = sizeof(nodeBSocket);
                accept(mySocketFD, (struct sockaddr*)&nodeBSocket, &addrlen);
                break;
            case 2:
                addrlen = sizeof(nodeCSocket);
                accept(mySocketFD, (struct sockaddr*)&nodeCSocket, &addrlen);
                break;
            case 3:
                addrlen = sizeof(nodeDSocket);
                accept(mySocketFD, (struct sockaddr*)&nodeDSocket, &addrlen);
                break;
            case 4:
                addrlen = sizeof(nodeESocket);
                accept(mySocketFD, (struct sockaddr*)&nodeESocket, &addrlen);
                //Extra post so that A can go first and get past the semaphore when it comes to the loop later
                if(i == neighborCount - 1)
                    sem_post(semA);
                break;
            default:
                break;
        }
    }

    //Run until changes are finished
    while(1) {
        //Wait turn for the round on a semaphore
        switch(myNodeNumber) {
            case 0:
                sem_wait(semA);
                break;
            case 1:
                sem_wait(semB);
                break;
            case 2:
                sem_wait(semC);
                break;
            case 3:
                sem_wait(semD);
                break;
            case 4:
                sem_wait(semE);
                break;
            default:
                break;
        }

        //If we're done, exit
        if(finishedChanges) {
            //Print out final output for each node
            printf("\nNode %c DV = ", myNodeNumber + 65);
            printNodeLinks(myLinks);

            //Release the next node to print out final output
            switch(myNodeNumber) {
            case 0:
                sem_post(semB);
                break;
            case 1:
                sem_post(semC);
                break;
            case 2:
                sem_post(semD);
                break;
            case 3:
                sem_post(semE);
                break;
            case 4:
                printf("\nThe number of rounds till convergence (Round # when one of the nodes last updated its DV) = %d\n------", lastRoundChanged);
                break;
            default:
                break;
            }

            pthread_exit(NULL);
        }

        //Increment round count
        roundNumber++;

        //If we're the first node, set round tracking and check for finish
        if(myNodeNumber == 0 && changedThisCycle) {
            changedThisCycle = 0;
        }

        //Record current links, unless round is < 6 (which means initializing)
        if(roundNumber > 5) {
            for(int i = 0; i < 5; i++) {
                lastLinks[i] = myLinks[i];
            }
        }

        //Print out current round
        printf("-------\n");
        printf("Round %d: %c\n", roundNumber, (myNodeNumber + 65));

        //Update data, we read in everything incoming and sort it in the sscanf in the loop after initializing
        char buffer[100];
        int myLinksChanged;
        if(roundNumber > 5) {
            for(int i = 0; i < neighborCount; i++) {
                myLinksChanged = 0;
                read(mySocketFD, buffer, 99);
                sscanf(buffer,"%d %d %d %d %d %d", &senderNode, &senderLinks[0], &senderLinks[1], &senderLinks[2], &senderLinks[3], &senderLinks[4]);
                
                //Now update based on info we got, if the senderNode's weight + the weight of the distance in its DV is less than current, we replace
                for(int j = 0; j < 5; j++) {
                    if(myLinks[j] > senderLinks[j] + myLinks[senderNode]) {
                        myLinks[j] = senderLinks[j] + myLinks[senderNode]; 
                        myLinksChanged = 1;
                    } 
                }
                
                if(myLinksChanged) {
                    printf("New DV from info from node %c = ", senderNode + 65);
                    printNodeLinks(myLinks);
                    printf("\n");
                }
            }
        }

        //Print out current data compared to last data
        printf("Current DV = ");
        printNodeLinks(myLinks);
        printf("\nLast DV   =  ");
        printNodeLinks(lastLinks);
        printf("\nUpdated from the last DV or the same? ");
        if(compareLinks(myLinks, lastLinks))
            printf("The same\n");
        else {
            printf("Different\n");
            lastRoundChanged = roundNumber;
            changedThisCycle = 1;
        }

        //Send data to neighbors anyway, they can sort out if it's new
        //We'll just not note that it's new at the node if it isn't
        char myOutput[100];
        sprintf(myOutput, "%d %d %d %d %d %d", myNodeNumber, myLinks[0], myLinks[1], myLinks[2], myLinks[3], myLinks[4]); 
        for(int i = 0; i < 5; i++){
            if(neighborLinks[i] != 0) {
                switch(i) {
                    case 0:
                        send(toNodeAFD, myOutput, strlen(myOutput), 0);
                        break;
                    case 1:
                        send(toNodeBFD, myOutput, strlen(myOutput), 0);
                        break;
                    case 2:
                        send(toNodeCFD, myOutput, strlen(myOutput), 0);
                        break;
                    case 3:
                        send(toNodeDFD, myOutput, strlen(myOutput), 0);
                        break;
                    case 4:
                        send(toNodeEFD, myOutput, strlen(myOutput), 0);
                        break;
                    default:
                        break;
                }
                
                //Log sending the DVs to other nodes
                if(!compareLinks(myLinks, lastLinks)) {
                    printf("\nSending DV to node %c", i + 65);
                    printf("\nNode %c received DV from %c", i + 65, myNodeNumber + 65);
                    printf("\nNode %c will update on its turn", i + 65);
                    printf("\n");
                }
            }
        }

        //If we're the last node and no one made changes, indicate that we're done, then release all threads from semaphores
        if(myNodeNumber == 4 && changedThisCycle == 0) {
            finishedChanges++;
            printf("-------\nFinal output:");
        }
        
        //Post the next semaphore for the next thread to run before going back to wait on ours
        switch(myNodeNumber) {
            case 0:
                sem_post(semB);
                break;
            case 1:
                sem_post(semC);
                break;
            case 2:
                sem_post(semD);
                break;
            case 3:
                sem_post(semE);
                break;
            case 4:
                sem_post(semA);
                break;
            default:
                break;
        }
    }
    pthread_exit(NULL);
}

//Initialize the network based on network.txt
void network_init() {
    //Open the file for network.txt
    FILE* file = fopen("network.txt", "r");
    char buffer[100];

    //Read in the network topology for each node
    for(int i = 0; i < 5; i++) {
        fgets(buffer, sizeof(buffer), file);
        sscanf(buffer, "%d %d %d %d %d", &nodeList[i][0], &nodeList[i][1], &nodeList[i][2], &nodeList[i][3], &nodeList[i][4]);
    }

    //Close network.txt
    fclose(file);

    //Initialize semaphores
    semA = malloc(sizeof(sem_t));
    semB = malloc(sizeof(sem_t));
    semC = malloc(sizeof(sem_t));
    semD = malloc(sizeof(sem_t));
    semE = malloc(sizeof(sem_t));
    sem_init(semA, 0, 0);
    sem_init(semB, 0, 0);
    sem_init(semC, 0, 0);
    sem_init(semD, 0, 0);
    sem_init(semE, 0, 0);

    //Create threads for each node
    pthread_create(&nodeA, NULL, distanceVectorOps, nodeList[0]);
    pthread_create(&nodeB, NULL, distanceVectorOps, nodeList[1]);
    pthread_create(&nodeC, NULL, distanceVectorOps, nodeList[2]);
    pthread_create(&nodeD, NULL, distanceVectorOps, nodeList[3]);
    pthread_create(&nodeE, NULL, distanceVectorOps, nodeList[4]);

    //Wait for the threads to finish
    pthread_join(nodeA, NULL);
    pthread_join(nodeB, NULL);
    pthread_join(nodeC, NULL);
    pthread_join(nodeD, NULL);
    pthread_join(nodeE, NULL);

    //Cleanup
    sem_destroy(semA);
    sem_destroy(semB);
    sem_destroy(semC);
    sem_destroy(semD);
    sem_destroy(semE);
    free(semA);
    free(semB);
    free(semC);
    free(semD);
    free(semE);
}

int main(int argc, char* argv[]) {
    network_init();
}