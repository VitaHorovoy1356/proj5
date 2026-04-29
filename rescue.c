#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h> 
#include <stdbool.h>
#include <errno.h>


typedef struct 
{
   int id;
   
}rescuer_t;

pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_barrier_t barrier;
sem_t sem_lead;
sem_t second_sem;

int waiting_leads = 0;
int waiting_seconds = 0;
int lead_total = 0;
int second_total = 0;
bool assembling = false; 


void clipin(const char *type, int id)
{
    printf("%s [%d] clipped in!\n", type, id);
}


void check_team(void) 
{
    if (!assembling && waiting_leads >= 1 && waiting_seconds >= 2)
    {
        assembling = true; 
        waiting_leads--;
        waiting_seconds -= 2;
        
        sem_post(&sem_lead);
        sem_post(&second_sem);
        sem_post(&second_sem);
     }
}

void *lead_thread(void *arg)
{
    rescuer_t *lead = (rescuer_t *)arg;
    int result;
    
    pthread_mutex_lock(&mutex);
    waiting_leads++;
    check_team();
    pthread_mutex_unlock(&mutex);

    sem_wait(&sem_lead);

    clipin("lead", lead->id);
    result = pthread_barrier_wait(&barrier);
    printf("lead [%d] embarking!\n", lead->id);

    if (result == PTHREAD_BARRIER_SERIAL_THREAD)
    {
         pthread_mutex_lock(&mutex);
         assembling = false;
         check_team();
         pthread_mutex_unlock(&mutex);
    }

    free(lead);
    return NULL;
}

void *second_thread(void *arg)
{
      rescuer_t *second = (rescuer_t *)arg;
      int result;

      pthread_mutex_lock(&mutex);
      waiting_seconds++;
      check_team();
      pthread_mutex_unlock(&mutex);

      sem_wait(&second_sem);

      clipin("second", second->id);
      result = pthread_barrier_wait(&barrier);
      printf("second [%d] embarking!\n", second->id);

      if (result == PTHREAD_BARRIER_SERIAL_THREAD)
      {
          pthread_mutex_lock(&mutex);
          assembling = false;
          check_team();
          pthread_mutex_unlock(&mutex);
      }

       free(second);
       return NULL;
}

int main(int argc, char *argv[])
{
   int total_threads;
   int i;

   if (argc != 2)
   {
       fprintf(stderr, "Usage: %s <thread count>\n", argv[0]);
       return 1;
   }
  
   total_threads = atoi(argv[1]);
   if (total_threads <= 0)
   {
       fprintf(stderr, "Thread count must be positive.\n");
       return 1;
   }

   if (pthread_barrier_init(&barrier, NULL, 3) != 0) 
   {
       fprintf(stderr, "Barrier initialization falied.\n");
       return 1;
   }
 
   if (sem_init(&sem_lead, 0, 0) != 0)
   {
       fprintf(stderr, "Lead semaphore initialization falied.\n");
       pthread_barrier_destroy(&barrier);
       return 1;
   }

   if (sem_init(&second_sem, 0, 0) != 0)
   {
       fprintf(stderr, "Second semaphore initialization falied.\n");
       sem_destroy(&sem_lead);
       pthread_barrier_destroy(&barrier);
       return 1;
   }

   srand((unsigned int)time(NULL));

   printf("Rescue simulation has begun.\n");

   for (i = 0; i < total_threads;i++)
   {
        pthread_t tid; 
        rescuer_t *rescuer;
        int r;
       
        rescuer = malloc(sizeof(rescuer_t));
        if (rescuer == NULL)
        {
            fprintf(stderr, "Memory allocation falied,\n");
            break;
        }

        r = rand() % 3;

        if (r == 0)
        {
            lead_total++;
            rescuer->id = lead_total;
            if (pthread_create(&tid, NULL, lead_thread, rescuer) != 0)
            {
                fprintf(stderr, "Falied to create lead thread\n");
                free(rescuer);
                break;
            }
        }else {
             second_total++;
             rescuer->id = second_total;

             if (pthread_create(&tid, NULL, second_thread, rescuer) != 0)
             {
                 fprintf(stderr, "Falied to create second thread\n");
                 free(rescuer);
                 break;
             }
        }

        pthread_detach(tid);
        sleep(1);
   }

   sleep(3);

   printf("Rescue simulation ended:\n");
   printf("lead threads: %d\n", lead_total);
   printf("second threads: %d\n", second_total);

   sem_destroy(&sem_lead);
   sem_destroy(&second_sem);
   pthread_barrier_destroy(&barrier);
   pthread_mutex_destroy(&mutex); 

   return 0;
}







