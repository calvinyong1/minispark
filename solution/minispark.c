#include "minispark.h"
#include <stdlib.h>
#include <stdarg.h>
#include <stdio.h>
#include <time.h>
#include <unistd.h>
// Getting the elapsed time in microseconds between two timespecs:
//    duration = TIME_DIFF_MICROS(metric->created, metric->scheduled);
// Use `print_formatted_metric(...)` to write a metric to the logfile. 
//
static ThreadPool* threadpool = NULL;

void print_formatted_metric(TaskMetric* metric, FILE* fp) {
  fprintf(fp, "RDD %p Part %d Trans %d -- creation %10jd.%06ld, scheduled %10jd.%06ld, execution (usec) %ld\n",
    metric->rdd, metric->pnum, metric->rdd->trans,
    metric->created.tv_sec, metric->created.tv_nsec / 1000,
    metric->scheduled.tv_sec, metric->scheduled.tv_nsec / 1000,
    metric->duration);
}

int max(int a, int b) {
  return a > b ? a : b;
}

List* list_init() {
  List* l = malloc(sizeof(List));
  if (l == NULL) {
    printf("error mallocing new list\n");
    exit(1);
  }

  Node* head = malloc(sizeof(Node)); // dummy node
  if (head == NULL) {
    printf("error mallocing new node\n");
    exit(1);
  }

  Node* tail = malloc(sizeof(Node)); // dummy tail
  if (tail == NULL) {
    printf("error mallocing new node\n");
    exit(1);
  }

  head->prev = NULL;
  head->next = tail;
  head->data = NULL;

  tail->prev = head;
  tail->next = NULL;
  tail->data = NULL;

  l->head = head;
  l->tail = tail;

  l->size = 0;

  return l;
}

Node* list_seek(List* l, size_t i) {
  Node* tmp = l->head->next;
  for (size_t j = 0; j < i; ++j) {
    tmp = tmp->next;
  }

  return tmp;
}

void list_add_elem(List* l, void* elem) {
  Node* node = malloc(sizeof(Node));
  if (node == NULL) {
    printf("error mallocing new node\n");
    exit(1);
  }

  node->data = elem;

  Node* second_to_last = l->tail->prev;
  second_to_last->next = node;
  node->prev = second_to_last;

  node->next = l->tail;
  l->tail->prev = node;
  ++l->size;
}

Node* list_front(List* l) {
  return l->head->next;
}

int list_empty(List* l) {
  if (l->head->next == l->tail)
    return 1;
  return 0;
}

// void list_create_partitions(List* l, int n) {
//   for (int i = 0; i < n; ++i)
//     list_add_elem(l, (void*)partition_node_init(rdd));
// }

void free_list(List* l) {
  Node* curr = l->head->next;
  while (curr && curr != l->tail) {
    Node* next = curr->next;
    free(curr->data);
    free(curr);
    curr = next;
  }

  free(l->head);
  free(l->tail);
  free(l);
}

PartitionNode* partition_node_init(RDD* rdd) {
  PartitionNode* p = malloc(sizeof(PartitionNode));
  if (p == NULL) {
    printf("error mallocing new PartitionNode\n");
    exit(1);
  }

  p->dataList = list_init();
  p->partitionDepList = list_init();
  p->parentList = list_init();
  p->isComplete = 0;
  p->npendingDeps = 0;
  p->submitted = 0;
  p->rdd = rdd;

  return p;
}

RDD* create_rdd(int numdeps, Transform t, void* fn, ...) {
  pthread_mutex_lock(&(threadpool->mutexlock));
  RDD* rdd = malloc(sizeof(RDD));
  if (rdd == NULL) {
    printf("error mallocing new rdd\n");
    exit(1);
  }

  va_list args;
  va_start(args, fn);

  for (int i = 0; i < numdeps; i++) {
    RDD* dep = va_arg(args, RDD*);
    rdd->dependencies[i] = dep;
  }
  va_end(args);

  rdd->numdependencies = numdeps;
  rdd->trans = t;
  rdd->fn = fn;
  rdd->partitions = list_init();

  if (t == PARTITIONBY) {
    pthread_mutex_unlock(&(threadpool->mutexlock));
    return rdd;
  }

  // create numpartitions
  rdd->numpartitions = rdd->dependencies[0]->numpartitions;

  // iterate through all partitions in the partition list
  for (int i = 0; i < rdd->numpartitions; ++i) {
    PartitionNode* newPNode = partition_node_init(rdd);
    list_add_elem(rdd->partitions, newPNode);

    // iterate through every dependency's partition i and connect them bidirectionally
    for (int j = 0; j < numdeps; ++j) {
      PartitionNode* childPartition = list_seek(rdd->dependencies[j]->partitions, i)->data;

      list_add_elem(newPNode->partitionDepList, childPartition);
      list_add_elem(childPartition->parentList, newPNode);

      newPNode->npendingDeps += (childPartition->isComplete == 1) ? 0 : 1;
      // if(newPNode->npendingDeps == 0)

    }
  }

  pthread_mutex_unlock(&(threadpool->mutexlock));
  return rdd;
}

/* RDD constructors */
RDD* map(RDD* dep, Mapper fn) {
  RDD* ret = create_rdd(1, MAP, fn, dep);
  return ret;
}

RDD* filter(RDD* dep, Filter fn, void* ctx) {
  RDD* rdd = create_rdd(1, FILTER, fn, dep);
  rdd->ctx = ctx;
  return rdd;
}

RDD* partitionBy(RDD* dep, Partitioner fn, int numpartitions, void* ctx) {
  RDD* rdd = create_rdd(1, PARTITIONBY, fn, dep);
  rdd->numpartitions = numpartitions;

  pthread_mutex_lock(&(threadpool->mutexlock));
  // iterate through all partitions in the partition list
  for (int i = 0; i < numpartitions; ++i) {
    PartitionNode* newPNode = partition_node_init(rdd);
    list_add_elem(rdd->partitions, newPNode);

    // iterate through every dependency's partition i and connect them bidirectionally
    for (int j = 0; j < dep->numpartitions; ++j) {
      PartitionNode* childPartition = list_seek(dep->partitions, j)->data;

      list_add_elem(newPNode->partitionDepList, childPartition);
      list_add_elem(childPartition->parentList, newPNode);

      newPNode->npendingDeps += (childPartition->isComplete == 1) ? 0 : 1;
    }
  }
  pthread_mutex_unlock(&(threadpool->mutexlock));

  rdd->ctx = ctx;

  return rdd;
}

RDD* join(RDD* dep1, RDD* dep2, Joiner fn, void* ctx) {
  RDD* rdd = create_rdd(2, JOIN, fn, dep1, dep2);
  rdd->ctx = ctx;
  return rdd;
}

/* A special mapper */
void* identity(void* arg) {
  return arg;
}

/* Special RDD constructor.
 * By convention, this is how we read from input files.
 * */
RDD* RDDFromFiles(char** filenames, int numfiles) {
  pthread_mutex_lock(&(threadpool->mutexlock));
  RDD* rdd = malloc(sizeof(RDD));
  rdd->partitions = list_init();

  for (int i = 0; i < numfiles; i++)
  {
    FILE* fp = fopen(filenames[i], "r");
    if (fp == NULL) {
      perror("fopen");
      exit(1);
    }
    PartitionNode* newPNode = partition_node_init(rdd);
    list_add_elem(newPNode->dataList, fp);
    list_add_elem(rdd->partitions, newPNode);
    newPNode->isComplete = 1;
  }

  rdd->numdependencies = 0;
  rdd->numpartitions = numfiles;
  rdd->trans = FILE_BACKED;
  rdd->fn = (void*)identity;
  pthread_mutex_unlock(&(threadpool->mutexlock)); 
  return rdd;
}

void execute(RDD* rdd) {
  for (int i = 0; i < rdd->numdependencies; i++) {
    execute(rdd->dependencies[i]);
  }
  for (int i = 0; i < rdd->numpartitions; i++) {
    PartitionNode* p = list_seek(rdd->partitions, i)->data;

    Task* task = init_task(rdd, i);

    pthread_mutex_lock(&(threadpool->mutexlock));
    if (!p->submitted && p->npendingDeps <= 0 && p->rdd->trans == FILE_BACKED) {
      p->submitted = 1;
      thread_pool_submit(task);
    } else {
      // Partition not ready yet or already submitted; discard the pre-built task.
      free(task->metric);
      free(task);
    }
    pthread_mutex_unlock(&(threadpool->mutexlock));
  }

  return;
}


Task* init_task(RDD* rdd, int pnum) {
  Task* task = malloc(sizeof(Task));

  task->rdd = rdd;
  task->pnum = pnum;
  task->metric = malloc(sizeof(TaskMetric));
  if (!task->metric) {
    printf("error mallocing TaskMetric\n");
    free(task);
    exit(1);
  }

  // Record creation time
  clock_gettime(CLOCK_MONOTONIC, &task->metric->created);
  task->metric->rdd = rdd;
  task->metric->pnum = pnum;
  return task;
}

Task* get_task() {
  Node* head = threadpool->tasks->head;
  if (head->next == threadpool->tasks->tail)
    return NULL;

  Node* tmp = head->next;
  head->next = tmp->next;
  tmp->next->prev = head;

  Task* task = tmp->data;
  free(tmp);
  --threadpool->tasks->size;
  return task;
}

TaskMetric* get_taskmetric(MetricsQueue* queue) {
  Node* head = queue->metrics->head;
  if (head->next == queue->metrics->tail)
    return NULL;

  Node* tmp = head->next;
  head->next = tmp->next;
  tmp->next->prev = head;

  TaskMetric* metric = tmp->data;
  free(tmp);
  --queue->metrics->size;
  return metric;
}

void update_parent(PartitionNode* curr_partition_node, Node* parent_node, int pnum) {
  // Set isComplete under the lock so concurrent create_rdd / update_parent
  // calls that read isComplete always see a consistent value.
  pthread_mutex_lock(&(threadpool->mutexlock));
  curr_partition_node->isComplete = 1;
  pthread_mutex_unlock(&(threadpool->mutexlock));

  while (parent_node->data) {
    PartitionNode* curr_parent_partition_node = parent_node->data;
    pthread_mutex_lock(&(threadpool->mutexlock));
    Node* next_node = parent_node->next;
    --curr_parent_partition_node->npendingDeps;

    // wake up task
    if (!curr_parent_partition_node->submitted && curr_parent_partition_node->npendingDeps <= 0) {
      curr_parent_partition_node->submitted = 1;
      RDD* parent_rdd = (RDD*)curr_parent_partition_node->rdd;
      int parent_pnum;
      if (parent_rdd->trans == PARTITIONBY) {
        parent_pnum = 0;
        for (; parent_pnum < parent_rdd->numpartitions; parent_pnum++) {
          if (list_seek(parent_rdd->partitions, parent_pnum)->data == curr_parent_partition_node)
            break;
        }
      } else {
        parent_pnum = pnum;
      }
      thread_pool_submit(init_task(parent_rdd, parent_pnum));
    }

    pthread_mutex_unlock(&(threadpool->mutexlock));
    parent_node = next_node;  // use snapshot, not a post-unlock dereference
  }
}

void* workerfn() {
  while (1) {
    Task* currtask;

    pthread_mutex_lock(&(threadpool->mutexlock));
    while ((currtask = get_task()) == NULL && threadpool->shutdown == 0) 
      pthread_cond_wait(&(threadpool->jobpresent), &(threadpool->mutexlock));
    if (threadpool->shutdown && currtask == NULL) {
        pthread_mutex_unlock(&(threadpool->mutexlock));
        pthread_exit(NULL);
    }

    // working on a task now
    --threadpool->freethreads;

    // Record scheduled time
    clock_gettime(CLOCK_MONOTONIC, &(currtask->metric->scheduled));
    pthread_mutex_unlock(&(threadpool->mutexlock));

    struct timespec start_time, end_time;
    clock_gettime(CLOCK_MONOTONIC, &start_time);

    int pnum = currtask->pnum;

    RDD* currRDD = currtask->rdd;

    List* curr_partition_l = currRDD->partitions;
    PartitionNode* curr_partition_node = list_seek(curr_partition_l, pnum)->data;  // find the right partition node
    List* curr_data_l = curr_partition_node->dataList;

    if (currRDD->trans == FILE_BACKED) {
      update_parent(curr_partition_node, list_front(curr_partition_node->parentList), pnum);
      clock_gettime(CLOCK_MONOTONIC, &end_time); // end measuring time for file backed
      currtask->metric->duration = TIME_DIFF_MICROS(start_time, end_time);
      metrics_queue_submit(threadpool->metrics_queue, currtask->metric);
      pthread_mutex_lock(&(threadpool->mutexlock));
      ++threadpool->freethreads;
      pthread_cond_broadcast(&(threadpool->jobpresent));
      pthread_mutex_unlock(&(threadpool->mutexlock));
      free(currtask);
      continue;
    }
    // invariant: currRDD->partitions have the right number of partitions to work on
    List* dep_partition_l = currRDD->dependencies[0]->partitions;
    PartitionNode* dep_partition_node = list_seek(dep_partition_l, pnum)->data; // find the right dependency partition
    Node* dep_data_node = list_front(dep_partition_node->dataList);
    switch (currRDD->trans) {
    case MAP:
      Mapper mapfn = (Mapper)currRDD->fn;
      void* tmp;
    if (dep_partition_node->rdd->trans == FILE_BACKED) {
      while (dep_data_node->data) {
        while ((tmp = (void*)mapfn(dep_data_node->data)) != NULL){
          list_add_elem(curr_data_l, tmp); // add tmp to end of the current data list
        }
        dep_data_node = dep_data_node->next;
      }
    } else {
      while (dep_data_node->data) {
        tmp = (void*)mapfn(dep_data_node->data);
        if (tmp != NULL)
          list_add_elem(curr_data_l, tmp);
        dep_data_node = dep_data_node->next;
     }
    }
      break;

    case FILTER:
      Filter filterfn = (Filter)currRDD->fn;
      while (dep_data_node->data) {
        // create a new copy of the filtered data and append to the current data list
        if (filterfn(dep_data_node->data, currRDD->ctx) == 1)
          list_add_elem(curr_data_l, dep_data_node->data);

        dep_data_node = dep_data_node->next;
      }
      break;

    case JOIN:
      
      Joiner joinfn = (Joiner)currRDD->fn;
      // get the right partition
      List* dep1_partition_l = currRDD->dependencies[0]->partitions;
      List* dep2_partition_l = currRDD->dependencies[1]->partitions;
      // get the list of data
      PartitionNode* dep1_partition_node = (PartitionNode*)list_seek(dep1_partition_l, pnum)->data;
      PartitionNode* dep2_partition_node = (PartitionNode*)list_seek(dep2_partition_l, pnum)->data;

      Node* dep1_data_node = list_front(dep1_partition_node->dataList);

      // iterate all data in dep1
      while (dep1_data_node->data) {
        Node* dep2_data_node = list_front(dep2_partition_node->dataList);

        // iterate all data in dep2
        while (dep2_data_node->data) {
          void* tmp = joinfn(dep1_data_node->data, dep2_data_node->data, currRDD->ctx);
          if (tmp)
            list_add_elem(curr_data_l, tmp);

          dep2_data_node = dep2_data_node->next;
        }
        dep1_data_node = dep1_data_node->next;
      }
      break;

    case PARTITIONBY:
      Partitioner pbfn = (Partitioner)currRDD->fn;
      Node* dep_node = list_front(dep_partition_l);

      // iterate over all partitions
      while (dep_node->data) {
        dep_partition_node = dep_node->data;  // Have to start from the first partition in the child for PartitionBy

        List* dep_data_list = dep_partition_node->dataList;
        dep_data_node = list_front(dep_data_list);

        // iterate over all data blocks in this partition
        while (dep_data_node->data) {
          if (pbfn(dep_data_node->data, currRDD->numpartitions, currRDD->ctx) == (unsigned long int) pnum)
            list_add_elem(curr_data_l, dep_data_node->data);

          dep_data_node = dep_data_node->next;
        }

        dep_node = dep_node->next;
      }
      break;

    case FILE_BACKED:
      break;
    }
    update_parent(curr_partition_node, list_front(curr_partition_node->parentList), pnum);
    clock_gettime(CLOCK_MONOTONIC, &end_time); // End measuring execution time
    currtask->metric->duration = TIME_DIFF_MICROS(start_time, end_time);

    // Submit metric to the queue
    metrics_queue_submit(threadpool->metrics_queue, currtask->metric);
    pthread_mutex_lock(&(threadpool->mutexlock));
    ++threadpool->freethreads;
    pthread_cond_broadcast(&(threadpool->jobpresent));
    pthread_mutex_unlock(&(threadpool->mutexlock));
    free(currtask);
  }
}

// Thread related API //
void thread_pool_init(int numthreads) {
  threadpool = malloc(sizeof(ThreadPool));
  if (threadpool == NULL) {
    printf("error mallocing threadpool\n");
    exit(1);
  }

  // create an array of threads
  threadpool->threads = malloc(sizeof(Thread) * numthreads);
  if (threadpool->threads == NULL) {
    printf("error mallocing threads\n");
    exit(1);
  }

  threadpool->tasks = list_init();
  threadpool->metrics_queue = metrics_queue_init();

  // init fields
  threadpool->numthreads = numthreads;
  threadpool->freethreads = numthreads;
  threadpool->shutdown = 0;

  pthread_mutex_init(&(threadpool->mutexlock), NULL);
  pthread_cond_init(&(threadpool->jobpresent), NULL);

  for (int i = 0; i < numthreads; ++i)
    pthread_create(&((threadpool->threads)[i].thread), NULL, workerfn, NULL);

  pthread_create(&threadpool->metrics_queue->monitor_thread, NULL, monitor_thread, threadpool->metrics_queue);
}

void thread_pool_destroy() {
  pthread_mutex_lock(&(threadpool->mutexlock));
  threadpool->shutdown = 1;
  pthread_cond_broadcast(&(threadpool->jobpresent));
  pthread_mutex_unlock(&(threadpool->mutexlock));

 // for (size_t i = 0; i < threadpool->numthreads; ++i) {
 //   pthread_cancel(threadpool->threads[i].thread);
 // }

  for (size_t i = 0; i < threadpool->numthreads; ++i) {
    pthread_join(threadpool->threads[i].thread, NULL);
  }

  metrics_queue_destroy(threadpool->metrics_queue);

  // thread_pool_wait has already drained the task queue, so only the sentinel
  // head/tail nodes remain. free_list handles empty lists correctly.
  free_list(threadpool->tasks);

  free(threadpool->threads);

  pthread_mutex_destroy(&threadpool->mutexlock);
  pthread_cond_destroy(&threadpool->jobpresent);

  free(threadpool);
  threadpool = NULL;
}

void thread_pool_wait() {
  pthread_mutex_lock(&threadpool->mutexlock);
  while (threadpool->freethreads < threadpool->numthreads || !list_empty(threadpool->tasks)) {
    pthread_cond_wait(&threadpool->jobpresent, &threadpool->mutexlock);
  }
  pthread_mutex_unlock(&threadpool->mutexlock);
}

void thread_pool_submit(Task* task) {
  list_add_elem(threadpool->tasks, task);
  pthread_cond_broadcast(&(threadpool->jobpresent));
}

void MS_Run() {
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);

  if (sched_getaffinity(0, sizeof(set), &set) == -1) {
    perror("sched_getaffinity");
    exit(1);
  }

  int numcores = CPU_COUNT(&set);
#else
  int numcores = (int)sysconf(_SC_NPROCESSORS_ONLN);
  if (numcores < 1) numcores = 1;
#endif

  thread_pool_init(numcores);
}

void MS_TearDown() {
  thread_pool_wait();
  thread_pool_destroy();
  return;
}

int count(RDD* rdd) {
  execute(rdd);
  thread_pool_wait();

  int total_count = 0;
  // Iterate over all partitions
  for (int i = 0; i < rdd->numpartitions; ++i) {
    PartitionNode* partition = (PartitionNode*)list_seek(rdd->partitions, i)->data;
    Node* data_node = list_front(partition->dataList);
    // Count elements in the partition's dataList
    while (data_node->data && data_node != partition->dataList->tail) {
      total_count++;
      data_node = data_node->next;
    }
  }

  return total_count;
}

void print(RDD* rdd, Printer p) {
  execute(rdd);
  thread_pool_wait();

  // Iterate over all partitions
  for (int i = 0; i < rdd->numpartitions; ++i) {
    PartitionNode* partition = (PartitionNode*)list_seek(rdd->partitions, i)->data;
    Node* data_node = list_front(partition->dataList);
    while (data_node->data && data_node != partition->dataList->tail) {
      p(data_node->data);
      data_node = data_node->next;
    }
  }
}

MetricsQueue* metrics_queue_init() {
  MetricsQueue* queue = malloc(sizeof(MetricsQueue));
  if (!queue) {
    printf("error mallocing MetricsQueue\n");
    exit(1);
  }

  queue->metrics = list_init();
  queue->shutdown = 0;
  pthread_mutex_init(&queue->mutex, NULL);
  pthread_cond_init(&queue->metrics_available, NULL);

  return queue;
}

void metrics_queue_submit(MetricsQueue* queue, TaskMetric* metric) {
  pthread_mutex_lock(&queue->mutex);
  list_add_elem(queue->metrics, metric);
  pthread_cond_signal(&queue->metrics_available);
  pthread_mutex_unlock(&queue->mutex);
}

void metrics_queue_destroy(MetricsQueue* queue) {
  pthread_mutex_lock(&queue->mutex);
  queue->shutdown = 1;
  pthread_cond_broadcast(&queue->metrics_available);
  pthread_mutex_unlock(&queue->mutex);

  // Wait for the monitoring thread to exit
  pthread_join(queue->monitor_thread, NULL);

  // monitor_thread drains and frees every metric before exiting, so the list
  // only holds head/tail sentinels at this point.
  free_list(queue->metrics);

  pthread_mutex_destroy(&queue->mutex);
  pthread_cond_destroy(&queue->metrics_available);
  free(queue);
}

// Monitoring thread function
void* monitor_thread(void* arg) {
  MetricsQueue* queue = (MetricsQueue*)arg;
  FILE* fp = fopen("metrics.log", "w");
  if (!fp) {
    perror("fopen metrics.log");
    exit(1);
  }

  while (1) {
    pthread_mutex_lock(&queue->mutex);
    // Wait until there is at least one metric or a shutdown request.
    while (list_empty(queue->metrics) && !queue->shutdown) {
      pthread_cond_wait(&queue->metrics_available, &queue->mutex);
    }

    // FIX RC3 (monitor drain): drain the *entire* backlog before re-checking
    // shutdown. Previously only one metric was consumed per iteration, so a
    // burst of metrics arriving just before shutdown could be lost.
    while (!list_empty(queue->metrics)) {
      // FIX RC4 call-site: pass queue explicitly so get_taskmetric operates on
      // the correct mutex-protected list instead of the global threadpool.
      TaskMetric* metric = get_taskmetric(queue);
      pthread_mutex_unlock(&queue->mutex);
      print_formatted_metric(metric, fp);
      fflush(fp);
      free(metric);
      pthread_mutex_lock(&queue->mutex);
    }

    if (queue->shutdown) {
      fclose(fp);
      pthread_mutex_unlock(&queue->mutex);
      pthread_exit(NULL);
    }

    pthread_mutex_unlock(&queue->mutex);
  }

  return NULL; // Unreachable
}