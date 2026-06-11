// master.c
#include "common.h"

typedef struct {
    int worker_id;
    int socket_fd;
    bool alive;                 // Track worker status [cite: 42, 60]
    int current_load;           // Track current load [cite: 93, 178]
    time_t last_heartbeat;      // Track heartbeat [cite: 156, 179]
} WorkerInfo;                   // [cite: 174]

typedef enum { TASK_READY, TASK_RUNNING, TASK_COMPLETED } TaskStatus; // [cite: 184, 185, 187, 188]

typedef struct {
    int task_id;                // [cite: 183]
    TaskStatus status;          // [cite: 184]
    int input_val;
    int assigned_worker;        // [cite: 189]
} Task; // [cite: 181]

// Cấu trúc dữ liệu dùng chung (Shared Resources)
WorkerInfo workers[MAX_WORKERS];
int worker_count = 0;

Task task_queue[MAX_TASKS];
int total_tasks = 0;
int completed_tasks_count = 0; // Biến đếm số lượng task đã hoàn thành

SchedPolicy policy = POLICY_FIFO; 
int rr_index = 0;                 

// Biến lưu mốc thời gian để tính toán hiệu năng 
struct timespec start_time, end_time;
bool timer_started = false;

pthread_mutex_t mock_lock = PTHREAD_MUTEX_INITIALIZER; 

// Tìm worker tối ưu dựa trên chính sách lập lịch được chọn [cite: 6, 18]
int get_next_worker() {
    int selected_idx = -1;
    
    if (policy == POLICY_FIFO || policy == POLICY_RR) {
        int attempts = 0;
        while (attempts < worker_count) {
            int idx = (rr_index + attempts) % worker_count;
            if (workers[idx].alive) {
                selected_idx = idx;
                rr_index = (idx + 1) % worker_count;
                break;
            }
            attempts++;
        }
    } else if (policy == POLICY_LL) {
        int min_load = 1e9;
        for (int i = 0; i < worker_count; i++) {
            if (workers[i].alive && workers[i].current_load < min_load) {
                min_load = workers[i].current_load;
                selected_idx = i;
            }
        }
    }
    return selected_idx;
}

// Thread 2: Bộ lập lịch tác vụ (Scheduler Loop) [cite: 195, 196]
void* scheduler_thread(void* arg) {
    printf("[Master] Vòng lặp lập lịch bắt đầu...\n");
    while (1) {
        pthread_mutex_lock(&mock_lock); 
        
        for (int i = 0; i < total_tasks; i++) {
            if (task_queue[i].status == TASK_READY) {
                int w_idx = get_next_worker();
                if (w_idx != -1) {
                    // Bắt đầu bấm giờ ngay khi hệ thống phân phát Task đầu tiên
                    if (!timer_started) {
                        clock_gettime(CLOCK_MONOTONIC, &start_time);
                        timer_started = true;
                        printf("\n⏱️ [Timer] Bắt đầu tính giờ hệ thống...\n\n");
                    }

                    task_queue[i].status = TASK_RUNNING; 
                    task_queue[i].assigned_worker = workers[w_idx].worker_id; 
                    workers[w_idx].current_load++; 
                    
                    Message msg = {
                        .type = MSG_TASK,
                        .task_id = task_queue[i].task_id,
                        .input_val = task_queue[i].input_val
                    };
                    
                    if (send(workers[w_idx].socket_fd, &msg, sizeof(Message), 0) <= 0) {
                        task_queue[i].status = TASK_READY;
                        workers[w_idx].alive = false;
                    } else {
                        printf("[Master] Đã giao Task %d cho Worker %d\n", task_queue[i].task_id, workers[w_idx].worker_id);
                    }
                }
            }
        }
        
        pthread_mutex_unlock(&mock_lock);
        usleep(100000); 
    }
    return NULL;
}

// Thread 3: Giám sát Heartbeat và Phát hiện Node lỗi [cite: 43, 157, 197, 198]
void* heartbeat_monitor_thread(void* arg) {
    while (1) {
        sleep(1);
        time_t now = time(NULL);
        pthread_mutex_lock(&mock_lock); 
        
        for (int i = 0; i < worker_count; i++) {
            if (workers[i].alive) {
                if (now - workers[i].last_heartbeat > TIMEOUT_INTERVAL) { // [cite: 159]
                    printf("\n⚠️ [Master] PHÁT HIỆN WORKER %d BỊ ĐỘT TỬ!\n", workers[i].worker_id); // [cite: 161]
                    workers[i].alive = false; 
                    close(workers[i].socket_fd);
                    
                    for (int j = 0; j < total_tasks; j++) {
                        if (task_queue[j].assigned_worker == workers[i].worker_id && task_queue[j].status == TASK_RUNNING) {
                            task_queue[j].status = TASK_READY; // [cite: 170]
                            printf("[Master] Thu hồi Task %d để lập lịch lại\n", task_queue[j].task_id); // [cite: 171]
                        }
                    }
                    workers[i].current_load = 0;
                }
            }
        }
        pthread_mutex_unlock(&mock_lock);
    }
    return NULL;
}

// Xử lý luồng riêng cho mỗi kết nối socket từ Worker [cite: 194]
// Xử lý luồng riêng cho mỗi kết nối socket từ Worker
void* client_handler(void* arg) {
    int client_fd = *(int*)arg;
    free(arg);
    Message msg;
    int registered_worker_id = -1;

    while (recv(client_fd, &msg, sizeof(Message), 0) > 0) {
        pthread_mutex_lock(&mock_lock); 
        
        if (msg.type == MSG_REGISTER) { 
            registered_worker_id = msg.worker_id;
            int idx = -1;
            for (int i = 0; i < worker_count; i++) {
                if (workers[i].worker_id == msg.worker_id) { idx = i; break; }
            }
            if (idx == -1) {
                idx = worker_count++;
            }
            workers[idx].worker_id = msg.worker_id; 
            workers[idx].socket_fd = client_fd;
            workers[idx].alive = true; 
            workers[idx].current_load = 0; 
            workers[idx].last_heartbeat = time(NULL); 
            printf("[Master] Worker %d đã Đăng ký thành công.\n", msg.worker_id);
            
        } else if (msg.type == MSG_HEARTBEAT) { 
            for (int i = 0; i < worker_count; i++) {
                if (workers[i].worker_id == msg.worker_id && workers[i].alive) {
                    workers[i].last_heartbeat = time(NULL); 
                    break;
                }
            }
            
        } else if (msg.type == MSG_RESULT) { 
            for (int i = 0; i < total_tasks; i++) {
                if (task_queue[i].task_id == msg.task_id && task_queue[i].status != TASK_COMPLETED) {
                    task_queue[i].status = TASK_COMPLETED; 
                    completed_tasks_count++;
                    printf("[Master] Task %d HOÀN THÀNH. Kết quả = %d (Từ Worker %d) [%d/%d]\n", 
                           msg.task_id, msg.output_val, msg.worker_id, completed_tasks_count, total_tasks);
                    
                    if (completed_tasks_count == total_tasks) {
                        clock_gettime(CLOCK_MONOTONIC, &end_time);
                        double elapsed = (end_time.tv_sec - start_time.tv_sec) + 
                                         (end_time.tv_nsec - start_time.tv_nsec) / 1000000000.0;
                        
                        printf("\n======================================================\n");
                        printf("🎉 BÁO CÁO THỬ NGHIỆM (EXPERIMENT REPORT):\n");
                        printf("  • Tổng số tác vụ: %d\n", total_tasks);
                        printf("  • Thuật toán áp dụng: %s\n", (policy == POLICY_FIFO) ? "FIFO" : (policy == POLICY_RR) ? "Round Robin" : "Least Loaded");
                        printf("  • Tổng thời gian hoàn thành: %.4f giây\n", elapsed);
                        printf("  • Năng suất xử lý (Throughput): %.2f tasks/giây\n", total_tasks / elapsed);
                        printf("======================================================\n\n");
                    }
                    break;
                }
            }
            for (int i = 0; i < worker_count; i++) {
                if (workers[i].worker_id == msg.worker_id) {
                    if (workers[i].current_load > 0) workers[i].current_load--; 
                    break;
                }
            }
        }
        
        pthread_mutex_unlock(&mock_lock);
    }

    // --- ĐOẠN ĐƯỢC SỬA ĐỂ PHỤC VỤ EXPERIMENT 3 ---
    // Khi thoát vòng lặp recv tức là Worker bị sập đột ngột (Ngắt kết nối Socket)
    pthread_mutex_lock(&mock_lock);
    if (registered_worker_id != -1) {
        printf("\n💥 [Master] Socket đứt! Worker %d đã mất kết nối đột ngột!\n", registered_worker_id);
        
        for (int i = 0; i < worker_count; i++) {
            if (workers[i].worker_id == registered_worker_id) {
                workers[i].alive = false; // Đánh dấu FAILED [cite: 161]
                workers[i].current_load = 0;
                break;
            }
        }

        // Tự động quét và THU HỒI NGAY LẬP TỨC các Task dở dang của Worker này
        for (int j = 0; j < total_tasks; j++) {
            if (task_queue[j].assigned_worker == registered_worker_id && task_queue[j].status == TASK_RUNNING) {
                task_queue[j].status = TASK_READY; // Chuyển RUNNING -> READY 
                task_queue[j].assigned_worker = -1;
                printf("[🛟 Recovery] Đã cứu hộ Task %d từ Worker sập, trả về hàng đợi!\n", task_queue[j].task_id);
            }
        }
    }
    pthread_mutex_unlock(&mock_lock);
    
    close(client_fd);
    return NULL;
}

void initialize_tasks(int count) {
    total_tasks = count;
    for (int i = 0; i < count; i++) {
        task_queue[i].task_id = i + 1;
        task_queue[i].status = TASK_READY; 
        task_queue[i].input_val = 500000 + (rand() % 100000); // Tăng độ nặng đầu vào để nhìn rõ thời gian chênh lệch
        task_queue[i].assigned_worker = -1;
    }
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        printf("Sử dụng: %s <Số lượng Task> <Thuật toán: FIFO|RR|LL>\n", argv[0]);
        return 1;
    }
    
    int num_tasks = atoi(argv[1]);
    if (strcmp(argv[2], "FIFO") == 0) policy = POLICY_FIFO;        
    else if (strcmp(argv[2], "RR") == 0) policy = POLICY_RR;        
    else if (strcmp(argv[2], "LL") == 0) policy = POLICY_LL;        

    initialize_tasks(num_tasks);

    int server_fd;
    struct sockaddr_in address;
    int opt = 1;

    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) == 0) {
        perror("Socket failed"); exit(EXIT_FAILURE);
    }
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);

    if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) < 0) {
        perror("Bind failed"); exit(EXIT_FAILURE);
    }
    if (listen(server_fd, 10) < 0) {
        perror("Listen failed"); exit(EXIT_FAILURE);
    }

    printf("[Master] Sẵn sàng lắng nghe trên cổng %d với thuật toán %s...\n", PORT, argv[2]);

    pthread_t sched_th, hb_th;
    pthread_create(&sched_th, NULL, scheduler_thread, NULL);       
    pthread_create(&hb_th, NULL, heartbeat_monitor_thread, NULL);  

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addrlen = sizeof(client_addr);
        int* new_socket = malloc(sizeof(int));
        *new_socket = accept(server_fd, (struct sockaddr*)&client_addr, &addrlen);
        if (*new_socket >= 0) {
            pthread_t client_th;
            pthread_create(&client_th, NULL, client_handler, new_socket);
            pthread_detach(client_th);
        } else {
            free(new_socket);
        }
    }

    close(server_fd);
    return 0;
}