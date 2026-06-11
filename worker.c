#include "common.h"

int my_id;
int sock_fd;

// Tác vụ tính toán CPU-intensive: Đếm số nguyên tố (Task A) [cite: 129, 130]
int compute_prime_count(int N) {
    int count = 0;
    for (int i = 2; i <= N; i++) {
        int is_prime = 1;
        for (int j = 2; j * j <= i; j++) {
            if (i % j == 0) { is_prime = 0; break; }
        }
        if (is_prime) count++;
    }
    return count;
}

// Thread 2: Gửi Heartbeat định kỳ 2 giây/lần [cite: 154, 202, 203]
void* heartbeat_sender_thread(void* arg) {
    Message hb_msg = { .type = MSG_HEARTBEAT, .worker_id = my_id }; // [cite: 126, 127]
    while (1) {
        send(sock_fd, &hb_msg, sizeof(Message), 0); // 
        sleep(HEARTBEAT_INTERVAL); // Ngủ 2 giây [cite: 154]
    }
    return NULL;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printf("Sử dụng: %s <Worker_ID>\n", argv[0]);
        return 1;
    }
    my_id = atoi(argv[1]);

    struct sockaddr_in serv_addr;
    if ((sock_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        printf("\n Lỗi tạo Socket \n"); return -1;
    }

    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT);
    
    // Kết nối đến Localhost Master
    if (inet_pton(AF_INET, "127.0.0.1", &serv_addr.sin_addr) <= 0) {
        printf("\nĐịa chỉ IP không hợp lệ\n"); return -1;
    }
    if (connect(sock_fd, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0) {
        printf("\nKết nối tới Master thất bại!\n"); return -1;
    }

    // Đăng ký thông tin ban đầu với Master [cite: 48, 53]
    Message reg_msg = { .type = MSG_REGISTER, .worker_id = my_id }; // [cite: 56, 107]
    send(sock_fd, &reg_msg, sizeof(Message), 0);
    printf("[Worker %d] Đã kết nối và đăng ký với Master.\n", my_id);

    // Bắt đầu chạy luồng Heartbeat riêng biệt [cite: 202, 203]
    pthread_t hb_th;
    pthread_create(&hb_th, NULL, heartbeat_sender_thread, NULL);
    pthread_detach(hb_th);

    // Thread 1: Chờ nhận Task từ Master và thực thi [cite: 49, 200, 201]
    Message incoming_msg;
    while (recv(sock_fd, &incoming_msg, sizeof(Message), 0) > 0) {
        if (incoming_msg.type == MSG_TASK) { // [cite: 111]
            printf("[Worker %d] Đang xử lý Task %d (Input: %d)...\n", 
                   my_id, incoming_msg.task_id, incoming_msg.input_val);
            
            // Xử lý tính toán CPU nặng 
            int result = compute_prime_count(incoming_msg.input_val); 
            
            // Đóng gói và gửi ngược kết quả về Master [cite: 50, 117]
            Message res_msg = {
                .type = MSG_RESULT, // [cite: 120]
                .worker_id = my_id,
                .task_id = incoming_msg.task_id, // [cite: 121]
                .output_val = result
            };
            send(sock_fd, &res_msg, sizeof(Message), 0); // [cite: 50]
            printf("[Worker %d] Đã hoàn tất và gửi kết quả cho Task %d.\n", my_id, incoming_msg.task_id);
        }
    }

    close(sock_fd);
    return 0;
}