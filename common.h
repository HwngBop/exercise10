// common.h
#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <time.h>
#include <stdbool.h>

#define PORT 8888
#define MAX_WORKERS 10
#define MAX_TASKS 200
#define HEARTBEAT_INTERVAL 2    // 2 giây
#define TIMEOUT_INTERVAL 6      // 6 giây để phát hiện lỗi

// Các loại thuật toán lập lịch
// common.h
// Thay đổi tên enum để tránh trùng lặp với hệ thống
typedef enum { POLICY_FIFO, POLICY_RR, POLICY_LL } SchedPolicy;
// Định nghĩa giao thức tin nhắn
typedef enum { MSG_REGISTER, MSG_TASK, MSG_RESULT, MSG_HEARTBEAT } MsgType;

typedef struct {
    MsgType type;
    int worker_id;
    int task_id;
    int input_val; // Dùng cho bài toán Prime Counting hoặc mô phỏng
    int output_val;
} Message;

#endif