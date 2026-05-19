#ifndef __minispark_h__
#define __minispark_h__

#define _GNU_SOURCE
#include <pthread.h>
#include <sched.h>
#include <sys/types.h>
#include <stdio.h>

#define MAXDEPS (2)
#define TIME_DIFF_MICROS(start, end) \
  (((end.tv_sec - start.tv_sec) * 1000000L) + ((end.tv_nsec - start.tv_nsec) / 1000L))

struct RDD;
typedef struct RDD RDD; // forward decl. of struct RDD
typedef struct Task Task;
typedef struct ThreadPool ThreadPool;
typedef struct Node Node;
typedef struct List List;
struct MetricsQueue;
typedef struct MetricsQueue MetricsQueue;
typedef struct PartitionNode PartitionNode;

// Different function pointer types used by minispark
typedef void* (*Mapper)(void* arg);
typedef int (*Filter)(void* arg, void* pred);
typedef void* (*Joiner)(void* arg1, void* arg2, void* arg);
typedef unsigned long (*Partitioner)(void* arg, int numpartitions, void* ctx);
typedef void (*Printer)(void* arg);

typedef enum {
  MAP,
  FILTER,
  JOIN,
  PARTITIONBY,
  FILE_BACKED
} Transform;

struct RDD {
  Transform trans; // transform type, see enum
  void* fn; // transformation function
  void* ctx; // used by minispark lib functions
  List* partitions; // list of partitions
  int numpartitions;
  RDD* dependencies[MAXDEPS];
  int numdependencies; // 0, 1, or 2
};

typedef struct {
  struct timespec created;
  struct timespec scheduled;
  size_t duration; // in usec
  RDD* rdd;
  int pnum;
} TaskMetric;

struct Task {
  RDD* rdd;
  int pnum;
  TaskMetric* metric;
};

typedef struct {
  pthread_t thread;
  int status; // 1 is busy, 0 is free
  Task* task;
} Thread;

struct ThreadPool {
  Thread* threads;
  List* tasks;
  size_t numthreads;
  size_t freethreads;
  pthread_mutex_t mutexlock;
  pthread_cond_t jobpresent;
  int shutdown;
  MetricsQueue* metrics_queue;
};

struct MetricsQueue {
  List* metrics; // List of TaskMetric pointers
  pthread_mutex_t mutex;
  pthread_cond_t metrics_available;
  int shutdown;
  pthread_t monitor_thread;
};

struct Node {
  Node* next;
  Node* prev;
  void* data;
};

struct List{
  Node* head;
  Node* tail;
  int size;
};

struct PartitionNode{
  List* dataList;
  List* partitionDepList;
  List* parentList;
  int isComplete; // partition dependency complete flag
  int npendingDeps; // number of pending dependencies
  int submitted; // 1 once a task has been enqueued for this partition
  RDD* rdd;
};

//////// Thread Actions //////

void thread_pool_init(int numthreads);
void thread_pool_destroy();
void thread_pool_wait();
void thread_pool_submit(Task* task);

//////// actions ////////

// Return the total number of elements in "dataset"
int count(RDD* dataset);

// Print each element in "dataset" using "p".
// For example, p(element) for all elements.
void print(RDD* dataset, Printer p);

//////// transformations ////////

// Create an RDD with "rdd" as its dependency and "fn"
// as its transformation.
RDD* map(RDD* rdd, Mapper fn);

// Create an RDD with "rdd" as its dependency and "fn"
// as its transformation. "ctx" should be passed to "fn"
// when it is called as a Filter
RDD* filter(RDD* rdd, Filter fn, void* ctx);

// Create an RDD with two dependencies, "rdd1" and "rdd2"
// "ctx" should be passed to "fn" when it is called as a
// Joiner.
RDD* join(RDD* rdd1, RDD* rdd2, Joiner fn, void* ctx);

// Create an RDD with "rdd" as a dependency. The new RDD
// will have "numpartitions" number of partitions, which
// may be different than its dependency. "ctx" should be
// passed to "fn" when it is called as a Partitioner.
RDD* partitionBy(RDD* rdd, Partitioner fn, int numpartitions, void* ctx);

// Create an RDD which opens a list of files, one per
// partition. The number of partitions in the RDD will be
// equivalent to "numfiles."
RDD* RDDFromFiles(char* filenames[], int numfiles);

//////// MiniSpark ////////
// Submits work to the thread pool to materialize "rdd".
void execute(RDD* rdd);

// Creates the thread pool and monitoring thread.
void MS_Run();

// Waits for work to be complete, destroys the thread pool, and frees
// all RDDs allocated during runtime.
void MS_TearDown();

Task* init_task(RDD* rdd, int pnum);
// internal //
List* list_init();
void list_add_elem(List* l, void* elem);
Node* list_seek(List* l, size_t i);
Node* list_front(List* l);
int list_empty(List* l);
void list_create_partitions(List* l, int n);
void free_list(List* l);
PartitionNode* partition_node_init(RDD* rdd);

MetricsQueue* metrics_queue_init();
void metrics_queue_submit(MetricsQueue* queue, TaskMetric* metric);
void metrics_queue_destroy(MetricsQueue* queue);
void* monitor_thread(void* arg); // Monitoring thread function
#endif
