# Lock_Free_Queue

这个项目用于学习 C++20 多线程编程，核心包含：

- **Hazard Domain**：用于 Hazard Pointer 方案下的内存安全回收。
- **MS Queue**：Michael-Scott 无锁队列实现。
- **JThreadPool**：基于 `std::jthread` 的线程池，任务队列使用 MS Queue。
- **测试用例**：覆盖单线程 FIFO、多生产者多消费者并发、线程池任务执行。

## 目录结构

- `include/lfq/hazard_domain.hpp`：Hazard Pointer 管理与回收域。
- `include/lfq/ms_queue.hpp`：无锁队列实现。
- `include/lfq/jthread_pool.hpp`：线程池实现。
- `tests/test_main.cpp`：基础并发测试。
- `CMakeLists.txt`：构建与测试入口。

## 构建

```bash
cmake -S . -B build
cmake --build build -j
```

## 运行测试

```bash
ctest --test-dir build --output-on-failure
```

或者直接运行测试二进制：

```bash
./build/lock_free_queue_tests
```
