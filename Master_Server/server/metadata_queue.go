package server

import "sync"

// MetadataQueue serializes namespace-changing jobs onto one worker so
// in-memory maps, Mongo metadata, and master_events stay in the same order.
type MetadataQueue struct {
	jobs     chan Job
	wg       sync.WaitGroup
	shutdown chan struct{}
	executor func(Job) interface{}
}

func NewMetadataQueue(queueSize int, executor func(Job) interface{}) *MetadataQueue {
	if queueSize <= 0 {
		queueSize = 100
	}
	q := &MetadataQueue{
		jobs:     make(chan Job, queueSize),
		shutdown: make(chan struct{}),
		executor: executor,
	}
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		for {
			select {
			case job := <-q.jobs:
				result := q.executor(job)
				if job.Response != nil && result != nil {
					job.Response <- result
				}
			case <-q.shutdown:
				return
			}
		}
	}()
	return q
}

func (q *MetadataQueue) SubmitJob(job Job) {
	q.jobs <- job
}

func (q *MetadataQueue) Shutdown() {
	close(q.shutdown)
	q.wg.Wait()
}
