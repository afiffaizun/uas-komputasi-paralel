#include <mpi.h>      // Library MPI
#include <stdio.h>    // Input Output
#include <stdlib.h>   // Fungsi malloc, free, atof
#include <string.h>   // Fungsi string
#include <float.h>    // DBL_MAX

// Maksimum jumlah data yang dapat dibaca
#define MAX_DATA 1000

// Struktur untuk menyimpan data mahasiswa
typedef struct {
    char nim[20];      // NIM mahasiswa
    double nilai;      // Nilai mahasiswa
} Mahasiswa;

int main(int argc, char *argv[]) {

    int rank, size;

    // Inisialisasi MPI
    MPI_Init(&argc, &argv);

    // Mendapatkan ID proses
    // Rank 0 = Master
    // Rank > 0 = Worker
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    // Mendapatkan jumlah total proses yang berjalan
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    Mahasiswa data[MAX_DATA];

    // Array untuk menyimpan nilai saja
    double *nilai = NULL;

    // Jumlah total data yang dibaca dari file
    int total_data = 0;

    // MASTER MEMBACA FILE CSV
    if (rank == 0) {

        FILE *fp = fopen("data_nilai.csv", "r");

        if (fp == NULL) {
            printf("Gagal membuka file!\n");
            MPI_Abort(MPI_COMM_WORLD, 1);
        }

        char line[100];

        // Melewati baris header
        fgets(line, sizeof(line), fp);

        // Membaca data satu per satu
        while (fgets(line, sizeof(line), fp)) {

            // Ambil kolom pertama (NIM)
            char *token = strtok(line, ",");
            strcpy(data[total_data].nim, token);

            // Ambil kolom kedua (Nilai)
            token = strtok(NULL, ",");
            data[total_data].nilai = atof(token);

            total_data++;
        }

        fclose(fp);

        // Membuat array khusus nilai
        nilai = (double *)malloc(total_data * sizeof(double));

        for (int i = 0; i < total_data; i++) {
            nilai[i] = data[i].nilai;
        }
    }

    
    // KIRIM JUMLAH DATA KE SELURUH PROSES
    MPI_Bcast(&total_data, 1, MPI_INT, 0, MPI_COMM_WORLD);

   
    // Jumlah data dasar yang diterima setiap proses
    int chunk = total_data / size;

    // Sisa data yang tidak terbagi rata
    int remainder = total_data % size;

    int local_n;

    /*
     * Jika masih ada sisa data,
     * proses dengan rank lebih kecil mendapat
     * tambahan 1 data.
     */
    if (rank < remainder)
        local_n = chunk + 1;
    else
        local_n = chunk;

    // Menyimpan data lokal yang diterima proses
    double *local_data = (double *)malloc(local_n * sizeof(double));

    int *sendcounts = NULL;
    int *displs = NULL;

   
    // MASTER MENENTUKAN JUMLAH DATA DAN POSISI DATA
    if (rank == 0) {

        sendcounts = (int *)malloc(size * sizeof(int));
        displs = (int *)malloc(size * sizeof(int));

        int offset = 0;

        for (int i = 0; i < size; i++) {

            sendcounts[i] = chunk;

            // Tambahkan 1 data jika termasuk penerima sisa
            if (i < remainder)
                sendcounts[i]++;

            // Posisi awal data yang dikirim
            displs[i] = offset;

            offset += sendcounts[i];
        }
    }

    // Mendistribusikan data nilai ke seluruh proses
    MPI_Scatterv(
        nilai,          // data sumber
        sendcounts,     // jumlah data tiap proses
        displs,         // posisi awal data
        MPI_DOUBLE,
        local_data,     // buffer penerima
        local_n,
        MPI_DOUBLE,
        0,
        MPI_COMM_WORLD
    );

    // PERHITUNGAN LOKAL PADA SETIAP PROSES
    double local_max = -DBL_MAX;
    double local_min = DBL_MAX;
    double local_sum = 0.0;

    for (int i = 0; i < local_n; i++) {

        // Cari maksimum lokal
        if (local_data[i] > local_max)
            local_max = local_data[i];

        // Cari minimum lokal
        if (local_data[i] < local_min)
            local_min = local_data[i];

        // Hitung total nilai lokal
        local_sum += local_data[i];
    }

    // VARIABEL UNTUK MENYIMPAN HASIL GLOBAL
    
    double global_max;
    double global_min;
    double global_sum;


    // Nilai maksimum global
    MPI_Reduce(
        &local_max,
        &global_max,
        1,
        MPI_DOUBLE,
        MPI_MAX,
        0,
        MPI_COMM_WORLD
    );

    // Nilai minimum global
    MPI_Reduce(
        &local_min,
        &global_min,
        1,
        MPI_DOUBLE,
        MPI_MIN,
        0,
        MPI_COMM_WORLD
    );

    // Total penjumlahan seluruh proses
    MPI_Reduce(
        &local_sum,
        &global_sum,
        1,
        MPI_DOUBLE,
        MPI_SUM,
        0,
        MPI_COMM_WORLD
    );

    // MASTER MENAMPILKAN HASIL AKHIR
    if (rank == 0) {

        // Menghitung rata-rata global
        double average = global_sum / total_data;

        printf("\n=================================\n");
        printf("HASIL PENGOLAHAN DATA NILAI\n");
        printf("=================================\n");
        printf("Jumlah Data    : %d\n", total_data);
        printf("Nilai Maksimum : %.2f\n", global_max);
        printf("Nilai Minimum  : %.2f\n", global_min);
        printf("Nilai Average  : %.2f\n", average);
        printf("=================================\n");
    }

    // MEMBERSIHKAN MEMORI
    free(local_data);

    if (rank == 0) {
        free(nilai);
        free(sendcounts);
        free(displs);
    }

    // MENGAKHIRI MPI
    MPI_Finalize();

    return 0;
}