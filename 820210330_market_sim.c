#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define MAX_LINE 256
#define MAX_PRODUCTS 10
#define MAX_GROUPS 10
#define MAX_REQUESTS_PER_GROUP 10

typedef struct {
    int customer_id;
    int product_id;
    int quantity;
} ProductRequest;

FILE *log_fp;
pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t stock_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t cashier_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t cashier_cv = PTHREAD_COND_INITIALIZER;

int active_cashiers = 0;
int num_customers;
int num_products;
int reservation_timeout_ms;
int max_concurrent_payments;
int stock[MAX_PRODUCTS];

ProductRequest requests[MAX_GROUPS][MAX_REQUESTS_PER_GROUP];
int group_sizes[MAX_GROUPS];
int num_groups = 0;

void read_input(const char *filename) {
    FILE *fp = fopen(filename, "r");
    if (!fp) {
        perror("Failed to open file");
        exit(EXIT_FAILURE);
    }

    char line[MAX_LINE];
    int config_lines = 0;
    int current_group = 0;
    group_sizes[current_group] = 0;

    while (fgets(line, sizeof(line), fp)) {
        line[strcspn(line, "\r\n")] = 0;
        if (strlen(line) == 0) {
            if (group_sizes[current_group] > 0) {
                current_group++;
                group_sizes[current_group] = 0;
            }
            continue;
        }

        if (config_lines < 5) {
            char *key = strtok(line, "=");
            char *value = strtok(NULL, "=");
            if (!key || !value) continue;

            if (strcmp(key, "num_customers") == 0) {
                num_customers = atoi(value);
            } else if (strcmp(key, "num_products") == 0) {
                num_products = atoi(value);
            } else if (strcmp(key, "reservation_timeout_ms") == 0) {
                reservation_timeout_ms = atoi(value);
            } else if (strcmp(key, "max_concurrent_payments") == 0) {
                max_concurrent_payments = atoi(value);
            } else if (strcmp(key, "initial_stock") == 0) {
                char *token = strtok(value, ",");
                int i = 0;
                while (token && i < MAX_PRODUCTS) {
                    stock[i++] = atoi(token);
                    token = strtok(NULL, ",");
                }
            }
            config_lines++;
        } else {
            char *token = strtok(line, ",");
            ProductRequest req;
            if (token) req.customer_id = atoi(token);
            token = strtok(NULL, ",");
            if (token) req.product_id = atoi(token);
            token = strtok(NULL, ",");
            if (token) req.quantity = atoi(token);

            requests[current_group][group_sizes[current_group]++] = req;
        }
    }

    fclose(fp);
    num_groups = current_group + (group_sizes[current_group] > 0 ? 1 : 0);
}

void* handle_request(void* arg) {
    ProductRequest *req = (ProductRequest *) arg;
    int cust_id = req->customer_id;
    int prod_id = req->product_id;
    int qty = req->quantity;

    int reserved = 0;
    int waited = 0;

    // İlk deneme: ürün sepete ekleniyor mu?
    pthread_mutex_lock(&stock_mutex);
    long t0 = time(NULL);
    pthread_mutex_lock(&log_mutex);
    fprintf(log_fp, "[%ld] Customer %d tried to add product %d (qty: %d) to cart | Stock: [", t0, cust_id, prod_id, qty);
    for (int i = 0; i < num_products; i++) {
        fprintf(log_fp, "product %d: %d", i, stock[i]);
        if (i < num_products - 1) fprintf(log_fp, ", ");
    }
    fprintf(log_fp, "] // ");
    if (stock[prod_id] >= qty) {
        stock[prod_id] -= qty;
        reserved = 1;
        fprintf(log_fp, "succeed\n");
    } else {
        fprintf(log_fp, "failed\n");
    }
    fflush(log_fp);
    pthread_mutex_unlock(&log_mutex);
    pthread_mutex_unlock(&stock_mutex);

    // Retry gerekiyorsa
    if (!reserved) {
        sleep(1);
        pthread_mutex_lock(&stock_mutex);
        long t_retry = time(NULL);
        pthread_mutex_lock(&log_mutex);
        fprintf(log_fp, "[%ld] Customer %d retry attempt | Stock: [", t_retry, cust_id);
        for (int i = 0; i < num_products; i++) {
            fprintf(log_fp, "product %d: %d", i, stock[i]);
            if (i < num_products - 1) fprintf(log_fp, ", ");
        }
        fprintf(log_fp, "] // ");
        if (stock[prod_id] >= qty) {
            stock[prod_id] -= qty;
            reserved = 1;
            fprintf(log_fp, "succeed\n");
        } else {
            fprintf(log_fp, "no more retry for this thread\n");
        }
        fflush(log_fp);
        pthread_mutex_unlock(&log_mutex);
        pthread_mutex_unlock(&stock_mutex);

        if (!reserved) {
            free(req);
            return NULL;
        }
    }

    // Satın alacak mı?
    int will_purchase = rand() % 2;
    if (will_purchase == 0) {
        sleep(reservation_timeout_ms / 1000);

        pthread_mutex_lock(&stock_mutex);
        stock[prod_id] += qty;
        pthread_mutex_unlock(&stock_mutex);

        long t_expired = time(NULL);
        pthread_mutex_lock(&log_mutex);
        fprintf(log_fp, "[%ld] Customer %d could not purchase product %d (qty: %d) in time. Timeout is expired !!! Product %d (qty: %d) returned to the stock ! | Stock: [", t_expired, cust_id, prod_id, qty, prod_id, qty);
        for (int i = 0; i < num_products; i++) {
            fprintf(log_fp, "product %d: %d", i, stock[i]);
            if (i < num_products - 1) fprintf(log_fp, ", ");
        }
        fprintf(log_fp, "]\n");
        fflush(log_fp);
        pthread_mutex_unlock(&log_mutex);

        free(req);
        return NULL;
    }

    long start_time = time(NULL);
    long deadline = start_time + (reservation_timeout_ms / 1000);

    while (1) {
        pthread_mutex_lock(&cashier_mutex);
        if (active_cashiers < max_concurrent_payments) {
            active_cashiers++;
            pthread_mutex_unlock(&cashier_mutex);

            // Eğer beklediyse retry logu
            if (waited) {
                long retry_ts = time(NULL);
                pthread_mutex_lock(&log_mutex);
                fprintf(log_fp, "[%ld] Customer %d (automatically) retried purchasing product %d (qty: %d) | Stock: [", retry_ts, cust_id, prod_id, qty);
                for (int i = 0; i < num_products; i++) {
                    fprintf(log_fp, "product %d: %d", i, stock[i]);
                    if (i < num_products - 1) fprintf(log_fp, ", ");
                }
                fprintf(log_fp, "] // checked for available cashier slot before timeout expired.\n");
                fflush(log_fp);
                pthread_mutex_unlock(&log_mutex);
            }

            long t_attempt = time(NULL);
            pthread_mutex_lock(&log_mutex);
            fprintf(log_fp, "[%ld] Customer %d attempted to purchase product %d (qty: %d) | Stock: [", t_attempt, cust_id, prod_id, qty);
            for (int i = 0; i < num_products; i++) {
                fprintf(log_fp, "product %d: %d", i, stock[i]);
                if (i < num_products - 1) fprintf(log_fp, ", ");
            }
            fprintf(log_fp, "]\n");
            fflush(log_fp);
            pthread_mutex_unlock(&log_mutex);

            sleep(1);  // ödeme süresi

            long t_paid = time(NULL);
            pthread_mutex_lock(&log_mutex);
            fprintf(log_fp, "[%ld] Customer %d purchased product %d (qty: %d) | Stock: [", t_paid, cust_id, prod_id, qty);
            for (int i = 0; i < num_products; i++) {
                fprintf(log_fp, "product %d: %d", i, stock[i]);
                if (i < num_products - 1) fprintf(log_fp, ", ");
            }
            fprintf(log_fp, "]\n");
            fflush(log_fp);
            pthread_mutex_unlock(&log_mutex);

            pthread_mutex_lock(&cashier_mutex);
            active_cashiers--;
            pthread_cond_signal(&cashier_cv);
            pthread_mutex_unlock(&cashier_mutex);

            break;
        } else {
            long now = time(NULL);
            if (now >= deadline) {
                pthread_mutex_unlock(&cashier_mutex);

                pthread_mutex_lock(&stock_mutex);
                stock[prod_id] += qty;
                pthread_mutex_unlock(&stock_mutex);

                pthread_mutex_lock(&log_mutex);
                fprintf(log_fp, "[%ld] Customer %d couldn't purchase product %d (qty: %d) and had to wait! (maximum number of concurrent payments reached!)\n", now, cust_id, prod_id, qty);
                fprintf(log_fp, "[%ld] Customer %d could not purchase product %d (qty: %d) in time. Timeout is expired !!! Product %d (qty: %d) returned to the stock ! | Stock: [", now, cust_id, prod_id, qty, prod_id, qty);
                for (int i = 0; i < num_products; i++) {
                    fprintf(log_fp, "product %d: %d", i, stock[i]);
                    if (i < num_products - 1) fprintf(log_fp, ", ");
                }
                fprintf(log_fp, "]\n");
                fflush(log_fp);
                pthread_mutex_unlock(&log_mutex);

                free(req);
                return NULL;
            }

            waited = 1;
            pthread_mutex_unlock(&cashier_mutex);
            sleep(1);
        }
    }

    free(req);
    return NULL;
}

// main steps:
// 1. Read input.txt and parse system configuration and product requests
// 2. For each request group, create threads with pthread_create
// 3. Wait for all threads with pthread_join
// 4. (Later) Cleanup mutexes, close files, etc.

int main() {
    srand(time(NULL));

    log_fp = fopen("log.txt", "w");
    if (!log_fp) {
        perror("Failed to open log.txt");
        exit(1);
    }

    read_input("input.txt");
    printf(">>> THIS IS A NEW BUILD <<<\n");

    long ts = time(NULL);
    printf("[%ld] Initial Stock: [", ts);
    pthread_mutex_lock(&log_mutex);
    fprintf(log_fp, "[%ld] Initial Stock: [", ts);

    for (int i = 0; i < num_products; i++) {
        printf("product %d: %d", i, stock[i]);
        fprintf(log_fp, "product %d: %d", i, stock[i]);

        if (i < num_products - 1) {
            printf(", ");
            fprintf(log_fp, ", ");
        }
    }
    printf("]\n");
    fprintf(log_fp, "]\n");
    fflush(log_fp);
    pthread_mutex_unlock(&log_mutex);


    printf("[DEBUG] num_customers = %d\n", num_customers);
    printf("[DEBUG] num_products = %d\n", num_products);
    printf("[DEBUG] reservation_timeout_ms = %d\n", reservation_timeout_ms);
    printf("[DEBUG] max_concurrent_payments = %d\n", max_concurrent_payments);
    printf("[DEBUG] initial_stock = [");
    for (int i = 0; i < num_products; i++) {
        printf("%d", stock[i]);
        if (i < num_products - 1) printf(", ");
    }
    printf("]\n");

    printf("[DEBUG] Total %d groups loaded.\n", num_groups);
    for (int g = 0; g < num_groups; g++) {
        printf("[DEBUG] Group %d (%d requests):\n", g + 1, group_sizes[g]);
        for (int r = 0; r < group_sizes[g]; r++) {
            ProductRequest req = requests[g][r];
            printf("   - Customer %d, Product %d, Quantity %d\n", req.customer_id, req.product_id, req.quantity);
        }
    }

    for (int g = 0; g < num_groups; g++) {
        int group_size = group_sizes[g];
        pthread_t threads[group_size];

        for (int r = 0; r < group_size; r++) {
            ProductRequest *req = malloc(sizeof(ProductRequest));
            *req = requests[g][r];

            if (pthread_create(&threads[r], NULL, handle_request, req) != 0) {
                perror("Failed to create thread");
                exit(1);
            }
        }

        for (int r = 0; r < group_size; r++) {
            pthread_join(threads[r], NULL);
        }
    }

    fclose(log_fp);
    return 0;
}
