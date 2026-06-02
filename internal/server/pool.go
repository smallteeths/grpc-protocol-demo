package server

import "sync"

// WorkerPool 是固定大小的协程池，用于“服务端 worker pool”特性：
// 用有限的 goroutine 处理业务，避免每个请求都新建 goroutine 导致的调度风暴与内存膨胀。
type WorkerPool struct {
	tasks   chan func()
	wg      sync.WaitGroup
	closeMu sync.Mutex
	closed  bool
}

// NewWorkerPool 启动 size 个 worker，任务队列长度为 queueLen。
func NewWorkerPool(size, queueLen int) *WorkerPool {
	if size <= 0 {
		size = 1
	}
	if queueLen < 0 {
		queueLen = 0
	}
	p := &WorkerPool{tasks: make(chan func(), queueLen)}
	p.wg.Add(size)
	for i := 0; i < size; i++ {
		go func() {
			defer p.wg.Done()
			for task := range p.tasks {
				task()
			}
		}()
	}
	return p
}

// Submit 尝试提交任务。队列满时返回 false（调用方据此返回“服务繁忙”），
// 从而实现背压而非无限堆积。
func (p *WorkerPool) Submit(task func()) bool {
	p.closeMu.Lock()
	if p.closed {
		p.closeMu.Unlock()
		return false
	}
	p.closeMu.Unlock()

	select {
	case p.tasks <- task:
		return true
	default:
		return false
	}
}

// Stop 关闭任务队列并等待所有在途任务执行完，配合优雅下线使用。
func (p *WorkerPool) Stop() {
	p.closeMu.Lock()
	if p.closed {
		p.closeMu.Unlock()
		return
	}
	p.closed = true
	close(p.tasks)
	p.closeMu.Unlock()
	p.wg.Wait()
}
