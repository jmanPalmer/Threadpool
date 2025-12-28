#include <stdio.h>
#include <unistd.h>
#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>


#define NUMOFTHREADS 157 //number of threads available to me, found on wsl via: ps -eLf | wc -l

//important type defs and variables
typedef void (*workFunc)(void *arg); //basically functions that are: void someFunc(void *args)


//initialize structs for work, threadpool

//objects used in our queue, needs a function that will execute and arguments to pass if any along with pointing to the next job
struct thread_work {
    workFunc function; //function we want the thread to use
    void* args; //arguments to pass
    struct thread_work* next; //points to the next task

}; typedef struct thread_work tWork;

//defines the threadpool
struct thread_pool{

    tWork* first;
    tWork* last;
    pthread_cond_t haveWork; //indicates if we have work still available in the work queue
    pthread_cond_t threadExited;//lets us know when a thread has exited
    pthread_mutex_t workLock; //lock for toggling have work
    int numOfThreads;
    bool stop; //indicates when we want to end the program

}; typedef struct thread_pool tPool;



static void* workLoop(void*arg); //the loop we send the workers into to sleep/wait for tasks. Must use void* funcName(void*arg) as return type since pthread expects this, static is just good since we just want to use in this single file
tPool* createPool(size_t numOfThreads); //function that initializes the workers
void addJob(void* pool, workFunc func, void* arg);
void* thread_pool_wait(tPool* threadPool);
void removeThreadPool(tPool* threadPool);
void clearWork(tPool* threadPool);

//since we are just playing around this will simply just occupy a worker for 30 seconds, want to test and utilize the multi thread worker pool
void goToSleep(void* args);
void count_string(void* arg);
void incrementTotal(void* total);


int main(){

    atomic_int total = 0;
    char* subStr;
    bool isExit = false;
    int input = 0;
    size_t threadNum;

    printf("How many threads would you like to use (2-127):");
    scanf("%zu", &threadNum);

    tPool* threadPool = createPool(threadNum);
    //keep going until user input is 4
    while(!isExit){
        printf("\nCURRENT TOTAL:%d\n", total);
        printf("Select job to queue:\n1.Add a specific number to total\n2.Count the number of times a substring appears in sample.txt\n3.sleep for 30 seconds\n4.Exit\n");
        scanf("%d",&input);

        switch(input){

            case 1:
                addJob(threadPool,incrementTotal,&total);
                break;
            case 2:
                subStr = malloc(100);
                printf("Please type the word that you wish to check for: ");
                scanf("%99s",subStr); //single word, just use scanf
                addJob(threadPool,count_string, subStr);
                break;
            case 3:
                addJob(threadPool,goToSleep,NULL);
                break;
            case 4:

                pthread_mutex_lock(&threadPool->workLock);
                threadPool->stop = true;
                isExit = true;
                clearWork(threadPool);//safe to clear queue since we already have our mutexes lock
                pthread_cond_broadcast(&threadPool->haveWork);
                pthread_mutex_unlock(&threadPool->workLock);

                //wait for all threads to shutdown
                thread_pool_wait(threadPool);

                //free up the thread pool
                removeThreadPool(threadPool);

                break;
            default:
                printf("Invalid input, please try again...\n");

        }



    }



}

//create the workers with pthread_create
tPool* createPool(size_t numOfThreads){

    pthread_t thread; //temp varriable for creating threads
    tPool* threadPool; //thread pool we keep track of
    size_t i; //use size_t to ensure it'll hold the same value on any compiler

    //initialzie memory with calloc, want all other fields to be "zeroed"
    //zeroed in this case meaning empty depending on type (pointers will be null, ints will be 0, etc)
    threadPool = calloc(1, sizeof(*threadPool));
    threadPool->numOfThreads = numOfThreads; //initialize witht he number given

    //initialize our important pthread variables
    pthread_mutex_init(&(threadPool->workLock), NULL); //initialize mutex with NULL values, &threadPool->haveWork bc first arg is a pointer to mutext, threadPool-workLock gives the actual mutex so we want to pass address with &
    pthread_cond_init(&(threadPool->haveWork), NULL); //similar explanation as above but for our conditional variable
    pthread_cond_init(&(threadPool->threadExited), NULL);
    threadPool->first = NULL;
    threadPool->last = NULL;
    threadPool->stop = false;

    //each iteration thread is overwritten but this is ok as we detach, no need to keep track of each thread, itll handle itself
    for(i =0; i<numOfThreads; i++){
        pthread_create(&thread,NULL,workLoop,threadPool); //create thread to run our workLoop on, pass threadPool so it will always have access to all important variables and queue
        pthread_detach(thread); //allows the thread to clean up itself instead of having to join, let the system handle our created thread,very useful for our thread pool
    }

    return threadPool;
}


//create a forever while loop that is constantly waiting on work to be available
static void* workLoop(void*arg){

    //get the thread pool that was passed from argument
    tPool* threadPool = (tPool*)arg;
    tWork* tempWork; //will be using this to access the work from the queue to run the function

    //outer while, keeps the thread running
    while(1){

        pthread_mutex_lock(&(threadPool->workLock)); //activate the lock since we could possibly be taking a job from the work list

        //mini loop that "sleeps" the thread, as long as there is no work and we have not stopped we are constantly sleeping/checking for work
        while(threadPool->first == NULL && !threadPool->stop){
            pthread_cond_wait(&threadPool->haveWork, &threadPool->workLock); //will put the current thread to sleep, release the mutex and then re aquires the mutex when it wakes up
        }


        
        //break out of the loop to handle shutdown if termination option was selected by the user
        if(threadPool->stop){ 
            threadPool->numOfThreads--;//decrease the number of threads
            break;
        }

        //out of inner loop so we have assumed we have found work, run the function from the given work object from the queue
        //get the job and update the queue
        tempWork = threadPool->first;

        threadPool->first = tempWork->next;//point to the next one
        if(tempWork->next == NULL){ 
            threadPool->last = NULL; //update accordingly
        }

        pthread_mutex_unlock(&threadPool->workLock); //release the lock so other threads can now start working with work queue while we run the function from this thread

        //run the function if not NULL and then free up the work object
        if(tempWork!=NULL){
            tempWork->function(tempWork->args);
            free(tempWork);
        }
    }

    //if breaks mutex might not unlock, we also want to broadcast that a thread has finished
    pthread_cond_broadcast(&(threadPool->threadExited));
    pthread_mutex_unlock(&threadPool->workLock);

    return NULL;

}

//takes our threadpool, desired function and adds it to the queue
void addJob(void* pool, workFunc func, void* arg){

    tWork* tempWork;
    tPool* threadPool = (tPool*)pool;

    //if somehow func is null do nothing and return
    if(func == NULL){
        return;
    }

    //allocate space, assign values and add to queue
    tempWork = malloc(sizeof(*tempWork));
    tempWork->function = func;
    tempWork->args = arg;
    tempWork->next = NULL;//set to null since its a queue it will be added to the end

    //lock because we are changing the queue
    pthread_mutex_lock(&(threadPool->workLock));

    //update queues current last next to be new last and new last being the new job with new last node
    if(threadPool->first == NULL){//empty queue, add it to the first
        threadPool->first = tempWork;
        threadPool->last = threadPool->first;
    }else{//else 

        threadPool->last->next = tempWork;
        threadPool->last = tempWork;
    }
    //finished changing, unlock and trigger conditional signal
    pthread_cond_broadcast(&(threadPool->haveWork));
    pthread_mutex_unlock(&(threadPool->workLock));

    
    return;
}

//delete functions, to handle the freeing up of memory and graceful shutdowns

void clearWork(tPool* threadPool){

    if(threadPool==NULL){
        return;
    }

    //no jobs already
    if(threadPool->first==NULL){
        return;
    }

    //can freely edit the queue as we only use this function once at the end already with a mutex lock
    tWork* tempWork1 = threadPool->first;
    tWork* tempWork2;

    while(tempWork1!=NULL){
        tempWork2 = tempWork1->next;
        free(tempWork1);
        tempWork1 = tempWork2;//step through the queue/linked list
    }

    return;


}

//will wait until all jobs have finished an exit
void* thread_pool_wait(tPool* threadPool){
    
    if(threadPool == NULL){
        return NULL;
    }

    pthread_mutex_lock(&(threadPool->workLock));
    while(threadPool->numOfThreads>0){

        pthread_cond_wait(&(threadPool->threadExited), &(threadPool->workLock));

    }
    pthread_mutex_unlock(&(threadPool->workLock));

    return NULL;
}

//free up the memory of the threadpool
void removeThreadPool(tPool* threadPool){

    pthread_mutex_destroy(&(threadPool->workLock));
    pthread_cond_destroy(&(threadPool->threadExited));
    pthread_cond_destroy(&(threadPool->haveWork));
    free(threadPool);
}

/*****Task Definitions*****/
void goToSleep( void* args){

    printf("\n**FROM THREAD: Going on my break...**\n");

    sleep(30);

    printf("\n**FROM THREAD: breaks over! back to work**\n");

}

void incrementTotal(void* total){

    atomic_int* totalPtr = (atomic_int*)total;

    //Found this out just now but there is a library for atomic addition that makes it safe for multi threads
    atomic_fetch_add(totalPtr, 1);

    return;

}

void count_string(void *arg)
{
    char *needle = (char *)arg;
    size_t needle_len = strlen(needle);
    size_t count = 0;

    FILE *fp = fopen("sample.txt", "r");
    if (!fp) {
        perror("fopen");
        return;
    }

    int c;
    long pos;

    //Naive O(n * m) search to increase the time and have thew worker work a little longer, 
    //this is so I can test out how the pool will react when all workers are busy
    while ((c = fgetc(fp)) != EOF) {

        if (c == needle[0]) {

            pos = ftell(fp); 
            size_t i;

            for (i = 1; i < needle_len; i++) {
                int next = fgetc(fp);
                if (next == EOF || next != needle[i]) {
                    break;
                }

                usleep(50);
            }

            if (i == needle_len) {
                count++;
            }

            fseek(fp, pos, SEEK_SET);
        }

        usleep(20);
    }

    fclose(fp);

    printf("\n**FROM THREAD: Found \"%s\" %zu times**\n", needle, count);
    if(needle!=NULL){
        free(needle);
        needle=NULL; //reset to NULL as we check for this at the end 
    }
    return;
}