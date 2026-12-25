# Tutorial: replikasi PostgreSQL dan SQL Server dengan Arus

Tutorial ini mereplikasi dua tabel PostgreSQL ke database lain dengan CDC: snapshot awal, lalu setiap insert, update, dan delete. Setelah itu job dimatikan paksa dan dilanjutkan, kolom baru ditambahkan di sumber, target diganti MySQL, dan pipeline dipindah ke cluster Flink lalu di-upgrade tanpa kehilangan posisi.

Semua perintah di sini sudah dijalankan terhadap database test kit (`testkit/docker-compose.yml`). Keluaran yang dikutip berasal dari run itu, dipotong seperlunya.

SQL Server, sebagai source (`arus.cdc-sqlserver`) maupun sebagai tujuan, dibahas di [bagian 9](#9-sql-server).

## Isi

1. [Persiapan](#1-persiapan)
2. [Database sumber dan tujuan](#2-database-sumber-dan-tujuan)
3. [Menulis pipeline](#3-menulis-pipeline)
4. [Memeriksa sebelum jalan: `validate` dan `probe`](#4-memeriksa-sebelum-jalan-validate-dan-probe)
5. [Menjalankan replikasi](#5-menjalankan-replikasi)
6. [Mati dan melanjutkan](#6-mati-dan-melanjutkan)
7. [Kolom baru di sumber](#7-kolom-baru-di-sumber)
8. [Target MySQL](#8-target-mysql)
9. [SQL Server](#9-sql-server)
10. [Setelan di `arus.properties`](#10-setelan-di-arusproperties)
11. [Di cluster Flink: deploy, upgrade, stop](#11-di-cluster-flink-deploy-upgrade-stop)
12. [Membersihkan](#12-membersihkan)
13. [Sebelum ke produksi](#13-sebelum-ke-produksi)
14. [Masalah umum](#14-masalah-umum)

## 1. Persiapan

Yang dibutuhkan: Java 21, Maven, dan Docker. Bangun engine dan plugin, lalu nyalakan database dan cluster Flink test kit:

```bash
mvn -B -DskipTests install
```

```bash
mkdir -p /tmp/arus-flink && chmod 777 /tmp/arus-flink
```

```bash
docker compose -f testkit/docker-compose.yml --profile cluster up -d --wait
```

Folder `/tmp/arus-flink` dipasang ke container Flink di path yang sama, dan dipakai di bagian 11. Container Flink berjalan sebagai user lain, karena itu folder ini perlu `chmod 777`.

Test kit menyediakan:

| Layanan | Alamat | User / password |
|---|---|---|
| PostgreSQL 16 (`wal_level=logical`) | `127.0.0.1:55510` | `arus` / `arus` |
| MySQL 8.4 | `127.0.0.1:55511` | `arus` / `arus`, root: `arus` |
| SQL Server 2022 (profile `sqlserver`, bagian 9) | `127.0.0.1:55513` | `sa` / `Arus_sa_2026!` |
| Flink 1.20 (REST) | `http://127.0.0.1:18081` | – |

Plugin terpasang di `arus-cli/target/plugins`, di sebelah `arus.jar`. Supaya perintahnya pendek, buat fungsi shell dari root repo:

```bash
arus() { java -jar /path/ke/arus/arus-cli/target/arus.jar "$@"; }
```

Ganti `/path/ke/arus` dengan path repo ini. Pastikan ketiga plugin terlihat:

```bash
arus plugins
```

```
arus.cdc-postgres@0.1.0  source  type cdc
arus.cdc-sqlserver@0.1.0  source  type cdc
arus.jdbc@0.1.0  sink  type jdbc
```

Password tidak pernah ditulis di pipeline. Pipeline merujuknya dengan `${env:NAMA}`. Tutorial ini memakai `E2E_DB_PASSWORD`, karena variabel itu juga sudah diset di task manager test kit (bagian 11 menjelaskan alasannya).

```bash
export E2E_DB_PASSWORD=arus
```

Kerjakan sisa tutorial di folder kosong, misalnya `mkdir toko && cd toko`.

## 2. Database sumber dan tujuan

Buat database sumber `toko` berisi dua tabel dengan data awal, dan database tujuan `toko_replika` di server yang sama:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d arus -c "CREATE DATABASE toko" -c "CREATE DATABASE toko_replika"
```

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko <<'SQL'
CREATE TABLE public.pelanggan (id bigint PRIMARY KEY, nama text NOT NULL, email text, kota text);
CREATE TABLE public.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL REFERENCES public.pelanggan(id),
  total numeric(12,2) NOT NULL, status varchar(10) NOT NULL, dibuat timestamptz NOT NULL DEFAULT now());
INSERT INTO public.pelanggan SELECT g, 'Pelanggan ' || g, 'p' || g || '@contoh.id',
  (ARRAY['Bandung','Jakarta','Surabaya'])[1 + g % 3] FROM generate_series(1, 1000) g;
INSERT INTO public.pesanan SELECT g, 1 + g % 1000, (g % 500) * 1000.50, 'baru', now() FROM generate_series(1, 5000) g;
ANALYZE;
SQL
```

**Arus tidak membuat tabel tujuan.** Buat sendiri dengan primary key yang sama:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko_replika <<'SQL'
CREATE TABLE public.pelanggan (id bigint PRIMARY KEY, nama text NOT NULL, email text, kota text);
CREATE TABLE public.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL,
  total numeric(12,2) NOT NULL, status varchar(10) NOT NULL, dibuat timestamptz NOT NULL);
SQL
```

Ada tiga hal yang perlu diketahui:
- **Upsert memakai primary key.** Tabel sumber tanpa primary key ditolak `validate`.
- **Foreign key sengaja tidak dibuat di tujuan.** Sink menulis upsert per baris, sehingga baris `pesanan` bisa tiba sebelum `pelanggan`-nya. Bila tujuan memerlukan foreign key, pakai `write_mode: ordered` (perubahan ditulis sesuai urutan commit sumber, dengan satu subtask sink) atau `foreign_keys: ignore`. Lihat spesifikasi §5.8, bagian "Constraint antarbaris".
- **`ANALYZE` membuat persen progres snapshot bisa ditaksir sejak awal.** Tanpanya `probe` memberi peringatan `row_estimates`.

## 3. Menulis pipeline

Simpan sebagai `pipeline.yaml`:

```yaml
pipeline: toko-replika@1              # nama@versi; versi naik setiap kali pipeline diubah
runtime: { parallelism: 1, checkpoint_interval: 10s }
source:
  id: source                          # node_id: posisi source di checkpoint terikat ke id ini
  type: cdc
  connector: arus.cdc-postgres@0.1.0
  hostname: 127.0.0.1
  port: 55510
  database: toko
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  tables: [public.pelanggan, public.pesanan]
  operations: [snapshot, insert, update, delete]
  snapshot: { mode: initial }         # initial: baca isi tabel dulu, lalu ikuti WAL; never: hanya perubahan baru
  slot: { name: arus_toko }           # replication slot; publication-nya bernama arus_<slot>
sink:
  id: sink
  type: jdbc
  connector: arus.jdbc@0.1.0
  url: jdbc:postgresql://127.0.0.1:55510/toko_replika
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  on_delete: delete                   # delete | soft_delete | ignore
```

- Tabel ditulis ke tabel bernama sama di tujuan. Untuk nama lain, tambahkan `table_mapping` (contohnya di bagian 8).
- Kunci yang salah ketik adalah galat, bukan diabaikan. Misalnya `chunk_size` di bawah `snapshot:` ditolak dengan petunjuk letak yang benar.

Pilihan sink lainnya:

| Kunci | Nilai | Bawaan |
|---|---|---|
| `on_truncate` | `fail`, `delete`, `ignore` | `fail` |
| `schema_change` | `fail`, `evolve`, `ignore` | `fail` |
| `write_mode` | `upsert`, `ordered` | `upsert` |
| `foreign_keys` | `enforce`, `ignore` | `enforce` |
| `bulk_write` | `copy` (PostgreSQL saja), `batch` | `copy` |
| `max_buffered_rows` | jumlah baris per subtask di memori sebelum di-spill ke `spill_table` | 100000 |

Spesifikasi lengkapnya ada di §5.8 [arus-spec.md](arus-spec.md).

## 4. Memeriksa sebelum jalan: `validate` dan `probe`

`validate` mengompilasi pipeline terhadap schema tabel sumber dan tujuan yang sebenarnya:

```bash
arus validate pipeline.yaml
```

```
toko-replika@1: ok, 2 table(s): [public.pelanggan [id], public.pesanan [id]]
```

Tipe yang tidak muat dan kolom yang hilang ditolak di tahap ini, bukan saat job sudah berjalan (contohnya di bagian 8). Exit code `1` berarti pipeline tidak valid.

`probe` memeriksa prasyarat di kedua database:

```bash
arus probe pipeline.yaml
```

```
OK    source connection: 16.14 (Debian 16.14-1.pgdg13+1)
OK    source wal_level: wal_level=logical (needs logical)
OK    source replication_privilege: REPLICATION role attribute
OK    source tables: public.pelanggan, public.pesanan
OK    source publication: arus_arus_toko is created on first start
OK    source row_estimates: pg_class.reltuples known
OK    source slot: arus_toko is created on first start (24 free)
WARN  source max_slot_wal_keep_size: -1 (unlimited): a stopped pipeline's slot can hold WAL until the disk is full; set a limit as the last guard (spec §5.6)
OK    sink connection: PostgreSQL 16.14 (Debian 16.14-1.pgdg13+1)
OK    sink spill table arus_spill: missing; created when the job is built
```

Bila slot-nya sudah ada, misalnya dari run sebelumnya atau dibuat DBA, `probe` juga mencoba membaca perubahan pertamanya (`slot_decoding`) tanpa memajukan slot. Slot yang dibuat sebelum publication-nya tidak bisa membaca perubahan yang di-commit di antara keduanya, di tabel mana pun, dan setiap restart akan gagal dengan galat yang sama. Probe melaporkannya sebagai `FAIL`. Slot yang sedang dipakai pipeline yang berjalan tidak diperiksa.

`probe` keluar dengan 1 bila ada check yang `FAIL` atau pipeline punya ERROR (plugin tidak terpasang, kunci salah ketik, tabel tujuan tidak ada). `WARN` tidak menggagalkannya.

Di database sungguhan, inilah yang biasanya perlu disiapkan admin database:
- `wal_level = logical`, yang butuh restart PostgreSQL;
- role dengan atribut `REPLICATION` dan hak `SELECT` atas tabelnya;
- publication `arus_<slot>` yang sudah memuat tabelnya, atau role yang memiliki tabel itu supaya Arus bisa membuatnya;
- `max_slot_wal_keep_size` yang terbatas, supaya slot pipeline yang mati tidak memenuhi disk (bagian 13).

## 5. Menjalankan replikasi

```bash
arus run pipeline.yaml --checkpoints chk/ --events events.jsonl --metrics-port 9249
```

`run` menjalankan job di Flink lokal dalam proses ini. Biarkan berjalan dan buka terminal kedua untuk langkah berikutnya. Yang tercetak:

```
arus: toko-replika@1 running as job 3e4a1abc..., parallelism 1; checkpoints in .../chk; metrics on port 9249
arus: event arus.snapshot.progress 0.0% (0/0 chunks, ETA unknown) ...
arus: event arus.snapshot.completed 100.0% (done) ...
arus: event arus.source.slot_lagging OK slot arus_toko: lag 0.0 MB, active, wal_status reserved ...
```

Penjelasan keluarannya:
- **Progres snapshot** dilaporkan sebagai event `arus.snapshot.progress` setiap 10% (`--progress-step`). Tabel di tutorial ini kecil, jadi angkanya langsung melompat ke 100%.
- **Event juga ditulis ke `events.jsonl`**, satu JSON per baris:

  ```json
  {"type":"arus.snapshot.progress","subject":"toko-replika@1","data":{"percent":0.0,"chunks_finished":0,"eta_seconds":-1,"tables":{"public.pelanggan":0.0,"public.pesanan":0.0}}, ...}
  ```

- **Sink menulis sesudah setiap checkpoint selesai**, jadi data muncul di tujuan dalam satu `checkpoint_interval`.

Periksa tujuan:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko_replika -c "SELECT (SELECT count(*) FROM pelanggan) AS pelanggan, (SELECT count(*) FROM pesanan) AS pesanan"
```

Hasilnya 1000 dan 5000. Sekarang ubah data sumber:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko <<'SQL'
INSERT INTO pelanggan VALUES (1001, 'Sari', 'sari@contoh.id', 'Medan');
INSERT INTO pesanan (id, pelanggan_id, total, status) VALUES (5001, 1001, 250000, 'baru');
UPDATE pesanan SET status = 'lunas' WHERE id <= 100;
DELETE FROM pesanan WHERE id = 5000;
SQL
```

Beberapa detik kemudian, tujuan berisi 5000 pesanan: 5001 masuk, 5000 terhapus, dan 100 pesanan berstatus `lunas`.

Metrik Prometheus ada di `http://localhost:9249/metrics`. Yang khas Arus:

| Metrik | Isi |
|---|---|
| `flink_taskmanager_job_task_operator_arus_replication_lag_ms` | waktu tulis di tujuan dikurangi waktu commit di sumber |
| `..._arus_sink_upserts_total`, `..._arus_sink_deletes_total` | baris yang ditulis |
| `..._arus_sink_copied_rows_total` | baris yang ditulis lewat `COPY` |
| `..._arus_sink_buffered_rows`, `..._arus_sink_spilled_rows_total` | buffer sink dan spill-nya |
| `flink_jobmanager_job_operator_coordinator_enumerator_arus_snapshot_percent` | progres snapshot, juga `_eta_seconds` dan `_done`; per tabel dengan prefix `..._enumerator_table_` |

## 6. Mati dan melanjutkan

Matikan `run` dengan paksa (`kill -9` atau tutup terminalnya), lalu ubah data selama pipeline mati:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "UPDATE pelanggan SET kota = 'Bogor' WHERE id <= 10" -c "INSERT INTO pesanan (id, pelanggan_id, total, status) VALUES (5002, 1, 10, 'baru')"
```

Replication slot menahan WAL selama pipeline mati. `monitor` memeriksanya tanpa job yang berjalan:

```bash
arus monitor pipeline.yaml
```

```
OK slot_lag: slot arus_toko: lag 0.0 MB, inactive for 0 s, wal_status reserved {lag_bytes=50520, active=0, inactive_seconds=0}
```

Exit code `monitor` adalah 10 untuk WARN, 11 untuk CRITICAL, 4 untuk slot yang hilang, dan 1 bila pemeriksaan tidak bisa jalan (database tidak terjangkau, plugin tidak terpasang, config source salah), jadi perintah ini bisa langsung dipakai di cron atau alat pemantau: hanya 0 yang berarti slot sehat. Ambangnya diatur di `slot`: `warn_lag_mb`, `critical_lag_mb`, `warn_inactive_min`.

Lanjutkan dari checkpoint terakhir:

```bash
arus run pipeline.yaml --checkpoints chk/ --restore latest
```

```
arus: toko-replika@1 running as job f687b3f3..., parallelism 1, restored from .../chk/3e4a1abc.../chk-6; ...
```

Sepuluh pelanggan pindah ke Bogor dan pesanan 5002 masuk. Tidak ada snapshot ulang dan tidak ada perubahan yang hilang. Perubahan yang sudah ditulis tetapi belum masuk checkpoint ditulis ulang sebagai upsert yang sama, jadi hasilnya tetap satu baris per primary key. `--restore latest` juga boleh disertai `--parallelism N` yang berbeda.

## 7. Kolom baru di sumber

Dengan `run` dari bagian 6 masih berjalan, tambahkan kolom di sumber:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "ALTER TABLE pelanggan ADD COLUMN telepon text" -c "UPDATE pelanggan SET telepon = '0812' WHERE id = 1"
```

Dengan bawaan `schema_change: fail`, pipeline berhenti dengan exit code 3 dan memberi tahu langkah berikutnya:

```
arus: pipeline stopped: SCHEMA_CHANGED public.pelanggan: new column(s) [telepon] (schema_change: fail)
arus: make a new pipeline version for the new schema and restore it from the last checkpoint (run --restore latest); the source position is kept
```

Untuk kolom ini, tambahkan kolom yang sama di tujuan. Tanpanya, `validate` versi berikutnya menolak dengan `column telepon is missing in public.pelanggan`.

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko_replika -c "ALTER TABLE pelanggan ADD COLUMN telepon text"
```

Supaya kolom berikutnya diteruskan otomatis, naikkan versi pipeline dan tambahkan `schema_change: evolve` di sink. Ubah `pipeline.yaml`:

```yaml
pipeline: toko-replika@2
# ... source sama ...
sink:
  # ... seperti sebelumnya ...
  on_delete: delete
  schema_change: evolve
```

```bash
arus run pipeline.yaml --checkpoints chk/ --restore latest
```

Kolom `telepon` pelanggan 1 berisi `0812`: update yang terjadi sebelum pipeline berhenti tidak hilang. Kini dengan `evolve`, kolom baru yang boleh kosong diteruskan sendiri:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "ALTER TABLE pesanan ADD COLUMN catatan text" -c "UPDATE pesanan SET catatan = 'kirim pagi' WHERE id = 1"
```

```
arus: pipeline stopped: SCHEMA_EVOLVED public.pesanan: new column(s) [catatan]
arus: schema evolved: public.pesanan [catatan]; added to the target: [catatan]
arus: toko-replika@2 running as job c903edcb..., parallelism 1, restored from .../chk-13; ...
```

`run` menambahkan kolom itu di tujuan, lalu melanjutkan dari checkpoint terakhir. Hapus kolom, ganti nama, dan ganti tipe tetap menghentikan pipeline seperti `fail`. `schema_change: ignore` membuang kolom baru.

Hentikan `run` dengan Ctrl-C sebelum lanjut.

## 8. Target MySQL

Sink yang sama menulis ke MySQL. Bedanya ada di URL, `table_mapping` (nama database MySQL adalah schema-nya), dan tipe kolom. Coba dulu dengan tipe yang terlihat wajar:

```bash
docker exec -i arus-testkit-mysql mysql -uroot -parus -e "CREATE DATABASE toko_replika; GRANT ALL ON toko_replika.* TO 'arus'@'%';
CREATE TABLE toko_replika.pelanggan (id BIGINT PRIMARY KEY, nama TEXT NOT NULL, email TEXT, kota TEXT, telepon TEXT);
CREATE TABLE toko_replika.pesanan (id BIGINT PRIMARY KEY, pelanggan_id BIGINT NOT NULL, total DECIMAL(12,2) NOT NULL,
  status VARCHAR(10) NOT NULL, dibuat DATETIME(6) NOT NULL, catatan TEXT);"
```

`mysql.yaml`:

```yaml
pipeline: toko-mysql@1
runtime: { parallelism: 1, checkpoint_interval: 10s }
source:
  id: source
  type: cdc
  connector: arus.cdc-postgres@0.1.0
  hostname: 127.0.0.1
  port: 55510
  database: toko
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  tables: [public.pelanggan, public.pesanan]
  operations: [snapshot, insert, update, delete]
  snapshot: { mode: initial }
  slot: { name: arus_toko_mysql }     # setiap pipeline punya slot sendiri
sink:
  id: sink
  type: jdbc
  connector: arus.jdbc@0.1.0
  url: jdbc:mysql://127.0.0.1:55511/toko_replika
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  table_mapping: { public.pelanggan: toko_replika.pelanggan, public.pesanan: toko_replika.pesanan }
```

```bash
arus validate mysql.yaml
```

```
ERROR sink.table_mapping.public.pelanggan: nama: STRING does not fit text (STRING(16383)) without losing information; use schema_cast to accept the loss
...
ERROR sink.table_mapping.public.pesanan: dibuat: TIMESTAMP_LTZ(6) does not fit datetime (TIMESTAMP(6)) without losing information; use schema_cast to accept the loss
```

`text` PostgreSQL tidak terbatas, sedangkan `TEXT` MySQL hanya 64 KB. `timestamptz` adalah satu titik waktu, sedangkan `DATETIME` tidak punya zona waktu. Arus menolak pemetaan yang bisa kehilangan data.

Ada dua jalan keluar. Pertama, pilih tipe yang muat:

```bash
docker exec -i arus-testkit-mysql mysql -uroot -parus -e "DROP DATABASE toko_replika; CREATE DATABASE toko_replika;
CREATE TABLE toko_replika.pelanggan (id BIGINT PRIMARY KEY, nama LONGTEXT NOT NULL, email LONGTEXT, kota LONGTEXT, telepon LONGTEXT);
CREATE TABLE toko_replika.pesanan (id BIGINT PRIMARY KEY, pelanggan_id BIGINT NOT NULL, total DECIMAL(12,2) NOT NULL,
  status VARCHAR(10) NOT NULL, dibuat TIMESTAMP(6) NOT NULL, catatan LONGTEXT);"
```

Kedua, terima kehilangannya secara eksplisit dengan node `schema_cast`, supaya keputusan itu tertulis di pipeline. Setelah tipenya muat, `validate` lolos, `probe` melaporkan `sink table toko_replika.pesanan: exists`, dan `arus run mysql.yaml --checkpoints chkm/` menyalin 1001 pelanggan dan 5000 pesanan.

MySQL hanya mendukung `bulk_write: batch` (bawaan untuk MySQL). `copy` di MySQL ditolak `validate`.

## 9. SQL Server

SQL Server bisa menjadi sumber, lewat plugin `arus.cdc-sqlserver`, dan bisa menjadi tujuan, lewat sink `arus.jdbc` dengan URL `jdbc:sqlserver:`. Test kit menyalakannya dengan profile terpisah, karena image-nya besar (sekitar 2,2 GB) dan memakai lisensi Developer Edition dari Microsoft (`ACCEPT_EULA=Y` di `testkit/docker-compose.yml`):

```bash
docker compose -f testkit/docker-compose.yml --profile sqlserver up -d --wait
```

Login `arus` belum ada di server itu. Buat sebagai `sa`:

```bash
ms() { docker exec -i arus-testkit-sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S 127.0.0.1 -U sa -P 'Arus_sa_2026!' -b "$@"; }
```

```bash
ms -Q "CREATE LOGIN arus WITH PASSWORD = 'arus', CHECK_POLICY = OFF"
```

### 9.1 SQL Server sebagai sumber

CDC SQL Server membaca change table yang diisi SQL Server Agent, bukan log transaksi secara langsung. Karena itu ada tiga syarat: Agent berjalan (test kit menyalakannya dengan `MSSQL_AGENT_ENABLED`), CDC aktif di database, dan setiap tabel punya *capture instance*. Ketiganya dikerjakan oleh pemilik database, bukan oleh Arus:

```bash
ms <<'SQL'
CREATE DATABASE toko;
GO
USE toko;
CREATE USER arus FOR LOGIN arus;
ALTER ROLE db_owner ADD MEMBER arus;
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.pelanggan (id bigint PRIMARY KEY, nama nvarchar(100) NOT NULL, email nvarchar(200), kota nvarchar(50));
CREATE TABLE dbo.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL REFERENCES dbo.pelanggan(id),
  total decimal(12,2) NOT NULL, status nvarchar(10) NOT NULL, dibuat datetimeoffset(6) NOT NULL DEFAULT SYSDATETIMEOFFSET());
WITH n AS (SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) g FROM sys.all_columns a CROSS JOIN sys.all_columns b)
INSERT INTO dbo.pelanggan SELECT g, CONCAT(N'Pelanggan ', g), CONCAT(N'p', g, N'@contoh.id'),
  CHOOSE(1 + g % 3, N'Bandung', N'Jakarta', N'Surabaya') FROM n WHERE g <= 1000;
WITH n AS (SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) g FROM sys.all_columns a CROSS JOIN sys.all_columns b)
INSERT INTO dbo.pesanan (id, pelanggan_id, total, status) SELECT g, 1 + g % 1000, (g % 500) * 1000.50, N'baru' FROM n;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'pelanggan', @role_name = NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'pesanan', @role_name = NULL;
SQL
```

`db_owner` dipakai supaya tutorial pendek. Di produksi cukup `SELECT` pada tabel sumber dan skema `cdc`, ditambah `VIEW DATABASE STATE` supaya `probe` dan `monitor` bisa membaca `sys.dm_cdc_log_scan_sessions`. Bila capture instance dibuat dengan `@role_name`, user Arus harus anggota role itu. `probe` memeriksanya.

Tujuannya database PostgreSQL `toko_dari_ms`:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d arus -c "CREATE DATABASE toko_dari_ms"
```

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko_dari_ms <<'SQL'
CREATE TABLE public.pelanggan (id bigint PRIMARY KEY, nama varchar(100) NOT NULL, email varchar(200), kota varchar(50));
CREATE TABLE public.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL, total numeric(12,2) NOT NULL,
  status varchar(10) NOT NULL, dibuat timestamptz(6) NOT NULL);
SQL
```

`ms.yaml`:

```yaml
pipeline: toko-dari-sqlserver@1
runtime: { parallelism: 1, checkpoint_interval: 10s }
source:
  id: source
  type: cdc
  connector: arus.cdc-sqlserver@0.1.0
  hostname: 127.0.0.1
  port: 55513
  database: toko
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  encrypt: false                      # test kit tanpa TLS; di produksi biarkan bawaan (true)
  tables: [dbo.pelanggan, dbo.pesanan]
  operations: [snapshot, insert, update, delete]
  snapshot: { mode: initial }
sink:
  id: sink
  type: jdbc
  connector: arus.jdbc@0.1.0
  url: jdbc:postgresql://127.0.0.1:55510/toko_dari_ms
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  table_mapping: { dbo.pelanggan: public.pelanggan, dbo.pesanan: public.pesanan }
  schema_change: evolve
```

Bedanya dengan source PostgreSQL:
- **Tidak ada slot.** Posisi pipeline adalah LSN SQL Server di checkpoint. Tidak ada yang ditahan di sumber atas nama pipeline, jadi tidak ada yang perlu dihapus sesudahnya.
- **`truncate` tidak ada di `operations`.** SQL Server menolak `TRUNCATE TABLE` pada tabel yang di-capture.
- **Koneksi terenkripsi secara bawaan.** `encrypt: true` dan `trust_server_certificate: false` berarti sertifikat server diperiksa. `validate` memberi peringatan untuk `encrypt: false` maupun `trust_server_certificate: true`.

```bash
arus validate ms.yaml
```

```
WARNING source.encrypt: false: the connection to SQL Server, password included, is not encrypted
toko-dari-sqlserver@1: ok, 2 table(s): [dbo.pelanggan [id], dbo.pesanan [id]]
```

```bash
arus probe ms.yaml
```

```
OK    source connection: Microsoft SQL Server 16.00.4335
OK    source cdc_database: CDC enabled for toko
OK    source tables: dbo.pelanggan, dbo.pesanan
OK    source capture_instances: every table is captured with all columns
OK    source capture_job: last scan 2 s ago
OK    source retention: 4320 min (3.0 days): a pipeline stopped longer than this loses changes and stops with SOURCE_LOST on restore
OK    sink connection: PostgreSQL 16.14 (Debian 16.14-1.pgdg13+1)
OK    sink spill table arus_spill: missing; created when the job is built
OK    sink table public.pelanggan: writable
OK    sink table public.pesanan: writable
```

`capture_job` gagal (FAIL) bila Agent tidak memindai log dalam 60 detik terakhir. Tanpa Agent, change table tidak terisi dan pipeline tidak menerima perubahan apa pun. `retention` adalah batas waktu pipeline boleh mati, dijelaskan di 9.3.

```bash
arus run ms.yaml --checkpoints chkms/
```

Snapshot 1000 pelanggan dan 5000 pesanan selesai dalam beberapa detik. Ubah sumber dari terminal lain:

```bash
ms -d toko -Q "UPDATE dbo.pesanan SET status = N'dibayar' WHERE id <= 10; DELETE FROM dbo.pesanan WHERE id = 5000;
INSERT INTO dbo.pelanggan VALUES (1001, N'Siti Nurhaliza', N'siti@contoh.id', N'Medan')"
```

Perubahan tiba di tujuan beberapa detik kemudian. Jedanya adalah selang pemindaian Agent (`pollinginterval`, bawaan 5 detik) ditambah selang baca Arus. `monitor` melaporkan jeda itu:

```bash
arus monitor ms.yaml
```

```
OK capture_lag: capture lag 5 s (last scan 5 s ago, latency 0 s), log_reuse_wait NOTHING {lag_seconds=5, scan_latency_seconds=0, seconds_since_scan=5}
```

Ambangnya diatur dengan `capture.warn_lag_s` (bawaan 60) dan `capture.critical_lag_s` (bawaan 600). Bila Agent berhenti, lag terus naik sampai WARN, lalu CRITICAL.

### 9.2 Kolom baru di sumber SQL Server

Capture instance hanya merekam kolom yang ada saat ia dibuat. `ALTER TABLE ... ADD` saja tidak membuat kolom baru ikut ke change table. Buat capture instance kedua untuk tabel itu:

```bash
ms -d toko <<'SQL'
ALTER TABLE dbo.pelanggan ADD telepon nvarchar(20) NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'pelanggan', @role_name = NULL,
  @capture_instance = N'dbo_pelanggan_v2';
GO
INSERT INTO dbo.pelanggan VALUES (1002, N'Budi', N'budi@contoh.id', N'Bogor', N'0812-1111');
UPDATE dbo.pelanggan SET telepon = N'0813-2222' WHERE id = 1;
SQL
```

Dengan `schema_change: evolve`, hasilnya sama dengan bagian 7:

```
arus: pipeline stopped: SCHEMA_EVOLVED dbo.pelanggan: new column(s) [telepon]
arus: schema evolved: dbo.pelanggan [telepon]; added to the target: [telepon]
arus: toko-dari-sqlserver@1 running as job d32ec7a6..., parallelism 1, restored from .../chk-6; checkpoints in chkms
```

Kedua baris itu sampai di tujuan beserta `telepon`. Sesudah pipeline membaca dari instance baru, instance lama bisa dihapus dengan `sys.sp_cdc_disable_table ... @capture_instance = N'dbo_pelanggan'`. SQL Server menyimpan paling banyak dua capture instance per tabel. Selama kolom baru belum punya instance, `probe` gagal di `capture_instances` dengan pesan `capture instance dbo_pelanggan does not capture [telepon]`.

### 9.3 Batas waktu pipeline boleh mati

Job cleanup CDC menghapus isi change table yang lebih tua dari `retention` (bawaan 4320 menit, 3 hari). Bila pipeline mati lebih lama dari itu, perubahan yang belum dibacanya ikut hilang. `run --restore` lalu menolak melanjutkan:

```
arus: pipeline stopped: SOURCE_LOST: the change tables may no longer hold all changes after the pipeline's position ...; possible gap; start without --restore for a new snapshot
```

Exit code-nya 4. Jalan keluarnya adalah snapshot baru: jalankan tanpa `--restore`, dengan folder checkpoint baru. Ini diuji di `SqlServerE2ETest` dengan retention 1 menit.

Pemeriksaan ini sengaja konservatif. SQL Server tidak mencatat dari LSN mana change table *tabel ini* masih utuh, hanya batas bawah database. Pipeline yang tabelnya sepi lebih lama dari retention, sementara tabel lain di database yang sama terus berubah, bisa dihentikan dengan `SOURCE_LOST` walau tidak ada yang hilang. Bila retention perlu lebih panjang dari waktu pemeliharaan terlama:

```sql
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 10080;   -- 7 hari, dalam menit
```

Change table yang lebih panjang menghabiskan lebih banyak ruang di database sumber.

### 9.4 SQL Server sebagai tujuan

Sink `arus.jdbc` menulis ke SQL Server dengan `MERGE ... WITH (HOLDLOCK)`, satu pernyataan per baris dalam batch. Pipeline berikut membawa `toko` PostgreSQL dari bagian 2 ke database SQL Server `toko_replika`:

```bash
ms <<'SQL'
CREATE DATABASE toko_replika;
GO
USE toko_replika;
CREATE USER arus FOR LOGIN arus;
ALTER ROLE db_owner ADD MEMBER arus;
CREATE TABLE dbo.pelanggan (id bigint PRIMARY KEY, nama nvarchar(100) NOT NULL, email nvarchar(200), kota nvarchar(50));
CREATE TABLE dbo.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL, total decimal(12,2) NOT NULL,
  status nvarchar(10) NOT NULL, dibuat datetime2(6) NOT NULL);
SQL
```

`ke-ms.yaml`:

```yaml
pipeline: toko-ke-sqlserver@1
runtime: { parallelism: 1, checkpoint_interval: 10s }
source:
  id: source
  type: cdc
  connector: arus.cdc-postgres@0.1.0
  hostname: 127.0.0.1
  port: 55510
  database: toko
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  tables: [public.pelanggan, public.pesanan]
  operations: [snapshot, insert, update, delete]
  snapshot: { mode: initial }
  slot: { name: arus_toko_ms }
sink:
  id: sink
  type: jdbc
  connector: arus.jdbc@0.1.0
  url: jdbc:sqlserver://127.0.0.1:55513;databaseName=toko_replika;encrypt=false
  username: arus
  password: ${env:E2E_DB_PASSWORD}
  table_mapping: { public.pelanggan: dbo.pelanggan, public.pesanan: dbo.pesanan }
```

```bash
arus validate ke-ms.yaml
```

```
ERROR sink.table_mapping.public.pelanggan: nama: STRING does not fit nvarchar (STRING(50)) without losing information; use schema_cast to accept the loss
ERROR sink.table_mapping.public.pelanggan: email: STRING does not fit nvarchar (STRING(100)) without losing information; use schema_cast to accept the loss
ERROR sink.table_mapping.public.pelanggan: kota: STRING does not fit nvarchar (STRING(25)) without losing information; use schema_cast to accept the loss
ERROR sink.table_mapping.public.pesanan: status: STRING(10) does not fit nvarchar (STRING(5)) without losing information; use schema_cast to accept the loss
ERROR sink.table_mapping.public.pesanan: dibuat: TIMESTAMP_LTZ(6) does not fit datetime2 (TIMESTAMP(6)) without losing information; use schema_cast to accept the loss
```

Dua hal yang mengejutkan di sini:
- **`nvarchar(n)` dihitung sebagai n/2 karakter.** `n` adalah jumlah unit UTF-16. Karakter di luar BMP (emoji, sebagian aksara CJK) memakai dua unit, jadi yang pasti muat hanya n/2 karakter. `status varchar(10)` PostgreSQL butuh `nvarchar(20)`. `varchar` SQL Server hanya diterima dengan collation UTF-8 (`..._UTF8`), dan panjangnya dihitung n/4. Collation lain tidak bisa menyimpan semua karakter Unicode.
- **`datetime2` tidak punya zona waktu.** `timestamptz` masuk ke `datetimeoffset`.

Dengan tipe yang muat, `validate` dan `probe` lolos, lalu `run` menyalin 1000 pelanggan dan 5000 pesanan:

```bash
ms -d toko_replika <<'SQL'
DROP TABLE dbo.pelanggan, dbo.pesanan;
CREATE TABLE dbo.pelanggan (id bigint PRIMARY KEY, nama nvarchar(max) NOT NULL, email nvarchar(max), kota nvarchar(max));
CREATE TABLE dbo.pesanan (id bigint PRIMARY KEY, pelanggan_id bigint NOT NULL, total decimal(12,2) NOT NULL,
  status nvarchar(20) NOT NULL, dibuat datetimeoffset(6) NOT NULL);
SQL
```

Yang berlaku di tujuan SQL Server:
- `bulk_write: copy` hanya untuk PostgreSQL. Tujuan SQL Server menulis dengan `batch`, bawaannya untuk URL `jdbc:sqlserver:`.
- `foreign_keys: ignore` ditolak `validate`. SQL Server tidak punya setelan per sesi untuk mematikan pemeriksaan foreign key, dan `ALTER TABLE ... NOCHECK CONSTRAINT` mematikannya untuk semua sesi. Bila tujuan punya foreign key, pakai `write_mode: ordered`.
- Tabel `arus_commits` (untuk `write_mode: ordered`) dan `arus_spill` dibuat di skema bawaan user (`dbo`). `probe` memeriksa hak `CREATE TABLE`-nya.
- `schema_change: evolve` menambah kolom dengan `ALTER TABLE ... ADD`, memakai tipe yang muat: `STRING(n)` menjadi `nvarchar(2n)`, `TIMESTAMP_LTZ` menjadi `datetimeoffset`, dan `JSON` menjadi `nvarchar(max)`.
- Jangan menaruh password di URL (`password=...`). URL tidak diperlakukan sebagai secret, jadi pakai kunci `password` dengan `${env:...}`.

Membersihkan:

```bash
ms -Q "DROP DATABASE toko; DROP DATABASE toko_replika"
```

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "SELECT pg_drop_replication_slot('arus_toko_ms')"
```

## 10. Setelan di `arus.properties`

Opsi yang selalu sama tidak perlu diulang di setiap perintah. Taruh di `arus.properties` di folder kerja, atau tunjuk file lain dengan `--config FILE` atau `ARUS_CONFIG`:

```properties
# opsi CLI tanpa --, untuk semua perintah atau <perintah>.<opsi> untuk satu perintah
flink=http://127.0.0.1:18081
deploy.checkpoints=file:///tmp/arus-flink/toko/checkpoints
savepoints=file:///tmp/arus-flink/toko/savepoints
run.metrics-port=9249
run.events=events.jsonl
# run dan deploy: restart beruntun sebelum job berhenti, dan detik tanpa gagal sebelum hitungannya mulai dari nol
restart-attempts=10
restart-reset-after=600
# default setelan connector per id plugin; pipeline yang menulis kuncinya tetap menang
connector.arus.jdbc.max_buffered_rows=50000
connector.arus.cdc-postgres.slot.warn_lag_mb=1024
```

Urutan prioritasnya:
- opsi: baris perintah, lalu `<perintah>.<opsi>`, lalu `<opsi>`, lalu bawaan;
- setelan connector: pipeline, lalu `connector.<id>.<kunci>`, lalu bawaan plugin.

Kunci yang salah ketik adalah galat, dengan saran kunci terdekat. Rinciannya ada di spesifikasi §5.7.

## 11. Di cluster Flink: deploy, upgrade, stop

`run` cocok untuk mencoba dan untuk satu mesin. Di cluster Flink, `deploy` mengirim job ke cluster dan CLI langsung selesai. Ada dua aturan yang perlu diperhatikan.

**Checkpoint dan savepoint harus di storage yang terlihat oleh cluster.** Di produksi itu `s3://`, `gs://`, `hdfs://`, dan sejenisnya. Di test kit, folder `/tmp/arus-flink` terpasang di path yang sama di host dan di container, jadi `file://` di bawahnya bisa dipakai. CLI mengingatkannya dengan `... is a path on this machine; the cluster must see it at the same path`. Buat foldernya dulu:

```bash
mkdir -p /tmp/arus-flink/toko/checkpoints /tmp/arus-flink/toko/savepoints && chmod -R 777 /tmp/arus-flink/toko
```

**Secret harus ada di task manager.** Password sink di-resolve oleh job di task manager, bukan oleh CLI. Variabel yang hanya diset di terminal Anda tidak terlihat di sana.
- Di test kit, task manager hanya punya `E2E_DB_PASSWORD`. Pipeline dengan `${env:NAMA_LAIN}` akan ter-deploy, lalu gagal di commit pertama dengan `writing 1 changes failed: IllegalArgumentException` dari `Secrets.resolve` dan restart berulang.
- Di produksi, set variabelnya di environment task manager, atau pakai `${file:...}` yang ada di setiap task manager.

### Memindahkan pipeline lokal ke cluster

Pipeline dari bagian 7 bisa dilanjutkan di cluster dari checkpoint lokal terakhirnya, asal checkpoint itu terlihat oleh cluster. Salin ke folder bersama:

```bash
cp -r "$(ls -d chk/*/chk-* | sort -V | tail -1)" /tmp/arus-flink/toko/lokal && chmod -R 777 /tmp/arus-flink/toko/lokal
```

`ls | sort -V` memilih checkpoint dengan nomor terbesar dari job terakhir. Bila ada beberapa folder job, pastikan yang terpilih memang milik run terakhir. Lalu naikkan versi menjadi `toko-replika@3` dan deploy. Dengan `arus.properties` dari bagian 10, `--flink` dan `--checkpoints` tidak perlu ditulis:

```bash
arus deploy pipeline.yaml --restore /tmp/arus-flink/toko/lokal
```

```
arus: toko-replika@3 deployed as job 4c1095ca..., parallelism 1, restored from file:///tmp/arus-flink/toko/lokal/; checkpoints in file:///tmp/arus-flink/toko/checkpoints/toko-replika, savepoints in ...
```

```bash
arus status
```

```
toko-replika@3                 4c1095ca5051b940a16829b62504f52b RUNNING    started 2026-12-24T06:39:10.037Z
  snapshot 100.0% (done) {public_pelanggan=100.0, public_pesanan=100.0}
```

Dashboard Flink ada di `http://127.0.0.1:18081`.

### Upgrade: menambah transform

Versi 4 merapikan email sebelum ditulis. Tambahkan `nodes` di antara source dan sink:

```yaml
pipeline: toko-replika@4
# ... source sama ...
nodes:
  - { id: rapikan-email, type: map, set: { email: "LOWER(TRIM(email))" }, tables: [public.pelanggan] }
sink:
  # ... sama ...
```

```bash
arus validate pipeline.yaml
```

```bash
arus deploy pipeline.yaml
```

```
arus: stopping toko-replika@3 (job 4c1095ca...) with a savepoint
arus: toko-replika@3 stopped at savepoint file:/tmp/arus-flink/toko/savepoints/savepoint-4c1095-ad770cf91120
arus: toko-replika@4 deployed as job a98ef875..., parallelism 1, restored from file:/tmp/arus-flink/toko/savepoints/savepoint-4c1095-ad770cf91120; ...
```

Deploy pipeline yang job-nya sedang berjalan selalu bekerja begini: versi lama dihentikan dengan savepoint, lalu versi baru dimulai dari savepoint itu.
- Posisi source dan state sink terbawa, karena `id` keduanya tetap.
- Bila versi baru gagal start, versi lama sudah tidak berjalan. Savepoint yang tercetak bisa di-deploy lagi dengan `--restore`, untuk versi mana pun.

Ekspresi di `map` dan `filter` memakai SQL yang hasilnya sama dengan Flink SQL, dan diperiksa saat `validate`. Primary key tidak boleh diubah atau dibuang. Transform berlaku untuk perubahan sesudah upgrade: baris lama di tujuan tidak ditulis ulang.

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "UPDATE pelanggan SET email = ' BUDI@Contoh.ID' WHERE id = 2"
```

Di tujuan, email pelanggan 2 menjadi `budi@contoh.id`.

### Stop

```bash
arus stop pipeline.yaml
```

```
arus: toko-replika@4 (job a98ef875...) stopped at savepoint file:/tmp/arus-flink/toko/savepoints/savepoint-a98ef8-373755a8a8a9
```

Deploy berikutnya dari savepoint itu (`--restore`) melanjutkan dari posisi yang sama.

Di cluster, tidak ada yang mengawasi job selain Flink. Dua akibatnya:
- `schema_change: evolve` menghentikan job seperti `fail`, karena tidak ada `run` yang menambahkan kolomnya;
- monitor slot hanya berjalan lewat `arus monitor`. Jadwalkan perintah itu, misalnya di cron.

## 12. Membersihkan

Slot dan publication tidak pernah dihapus otomatis, karena menghapusnya berarti posisi pipeline hilang. **Slot yang ditinggalkan menahan WAL sampai disk database penuh.** Untuk pipeline yang sudah tidak dipakai:

```bash
docker exec -i arus-testkit-postgres psql -U arus -d toko -c "SELECT pg_drop_replication_slot('arus_toko')" -c "DROP PUBLICATION arus_arus_toko"
```

Lakukan hal yang sama untuk `arus_toko_mysql`. Sesudahnya `arus monitor pipeline.yaml` melaporkan `ABSENT slot_lag: slot arus_toko does not exist`. Pipeline dengan nama slot yang sama akan mulai dari snapshot baru.

## 13. Sebelum ke produksi

- **Batasi WAL yang ditahan slot.** Set `max_slot_wal_keep_size` di database sumber, dan pasang ambang `slot.warn_lag_mb` / `critical_lag_mb` yang dipantau dengan `arus monitor`. Slot yang melewati batas dinyatakan hilang: pipeline berhenti dengan `SOURCE_LOST` (exit code 4) dan perlu snapshot ulang, bukan diam-diam melanjutkan dengan celah data.
- **`TRUNCATE` di sumber.** Tutorial ini tidak mendengar `truncate`, jadi `TRUNCATE` di sumber dibuang di source (hanya dihitung di metrik `cdc_skipped_total`) dan tujuan tetap berisi. Tambahkan `truncate` ke `operations`: dengan bawaan `on_truncate: fail` pipeline berhenti dengan `TRUNCATED` (exit code 5), dengan `delete` baris tujuan ikut dihapus (butuh parallelism sink 1).
- **Tabel besar.** `chunk_size` (bawaan 8096 baris) menentukan besar satu potongan snapshot. Buffer sink dibatasi `max_buffered_rows`, dan kelebihannya di-spill ke `spill_table` di tujuan sampai checkpoint selesai. Hasil uji beban ada di [roadmap.md](roadmap.md) M1.5.
- **Constraint di tujuan.** Foreign key dan UNIQUE selain primary key disebut `validate` dan `probe`. Kombinasi yang pasti gagal adalah galat.
- **Gangguan dan retry.** Galat sementara di sink (koneksi putus, deadlock, lock timeout, failover) dicoba ulang di committer: 5 kali dengan jeda 1, 2, 4, 8, dan 16 detik, tanpa me-restart job. Kalau masih gagal, atau galatnya dari source (database sumber mati, koneksi replikasi putus), Flink me-restart job dari checkpoint terakhir dengan jeda yang naik dari 2 detik sampai `restart-max-backoff` (bawaan 120). Job baru berhenti sesudah `restart-attempts` (bawaan 10) kali gagal beruntun. Job yang sudah berjalan `restart-reset-after` detik (bawaan 600) tanpa gagal memulai hitungannya dari nol, jadi gangguan pendek yang berjauhan tidak menumpuk. Setiap restart muncul sebagai event `arus.job.restarted` saat `run`, dan `arus status` keluar dengan 10 bila ada job yang sedang atau baru saja restart. "Baru saja" diukur dengan `restart-reset-after` yang dipakai saat job di-`deploy`.
- **Tujuan menolak data.** Galat data seperti constraint, panjang kolom, atau tipe dicoba ulang 5 kali dengan jeda 1 sampai 16 detik. Percobaan ulang ini menolong kalau penolakannya hanya soal urutan antar subtask sink, misalnya nilai UNIQUE yang dilepas atau baris induk yang ditulis di subtask lain, termasuk ketika subtask itu sendiri sedang mencoba ulang. Kalau tetap ditolak, pipeline berhenti dengan `REJECTED` (exit code 6) tanpa restart, karena restart hanya akan gagal dengan cara yang sama. Pesannya menyebut tabel dan constraint, bukan nilainya. Perubahan itu tetap tersimpan di checkpoint terakhir: perbaiki tujuan (atau pipeline, di versi baru), lalu `run --restore latest` akan menulisnya lagi.
- **Field sensitif.** `protect` di source mengenkripsi kolom sebelum masuk ke Flink, dan `decrypt` di sink membukanya kembali. Kuncinya dibuat dengan `arus keygen` (spesifikasi §5.10).

Exit code CLI:

| Code | Arti |
|---|---|
| 0 | ok |
| 1 | pipeline tidak valid atau job gagal; `probe`: ada check yang FAIL atau pipeline punya ERROR; `monitor`: tidak bisa memeriksa |
| 2 | salah pakai perintah |
| 3 | `SCHEMA_CHANGED` |
| 4 | `SOURCE_LOST` |
| 5 | `TRUNCATED` |
| 6 | `REJECTED`: tujuan menolak perubahan |
| 10, 11 | `monitor`: WARN, CRITICAL; `status`: 10 bila ada job yang sedang atau baru saja restart |

## 14. Masalah umum

| Gejala | Penyebab | Jalan keluar |
|---|---|---|
| `plugin arus.cdc-postgres@0.1.0 is not installed; installed: []` | `arus.jar` dijalankan dari salinan tanpa folder `plugins/` di sebelahnya | jalankan dari `arus-cli/target/`, atau pakai `--plugins DIR` / `ARUS_PLUGINS` |
| `${env:E2E_DB_PASSWORD} is not set` | variabel belum di-export | `export E2E_DB_PASSWORD=...` |
| `column X is missing in T` | tabel tujuan belum mengikuti sumber | tambahkan kolomnya di tujuan, atau `schema_change: evolve` |
| `... does not fit ... without losing information` | tipe tujuan lebih sempit | perlebar tipe tujuan, atau `schema_cast` |
| `target table T does not exist` | Arus tidak membuat tabel tujuan | buat tabelnya |
| `REJECTED: writing N changes failed: SQLState ... constraint X` | tujuan punya constraint atau kolom yang lebih sempit dari sumber | perbaiki tujuan, lalu `run --restore latest` |
| `SOURCE_LOST: slot ... cannot decode its changes: publication ... did not exist` (kode keluar 4); `FAIL source slot_decoding` di `probe` | slot dibuat sebelum publication-nya, atau publication di-drop lalu dibuat ulang, dan ada perubahan yang di-commit di antaranya | hapus slot (`SELECT pg_drop_replication_slot('...')`), lalu `run` tanpa `--restore`: slot dibuat ulang dan snapshot dibaca dari awal |
| `trying again in ... ms` di log | koneksi atau lock di tujuan bermasalah sesaat | tidak perlu apa-apa bila berhenti sendiri; kalau terus muncul, periksa database tujuan |
| job cluster `RESTARTING`, `Secrets.resolve` di exception | secret tidak ada di task manager | lihat bagian 11 |
| `Cannot find checkpoint or savepoint file/directory` saat deploy | path restore hanya ada di mesin lokal | taruh di storage yang terlihat oleh cluster |
| `mkdir: Permission denied` di `/tmp/arus-flink/...` | folder dibuat container Flink (user lain) | buat foldernya sendiri dulu dan `chmod 777` |
| peringatan `slot.drop.on.stop = true` di log | dari pembaca snapshot internal Flink CDC | slot pipeline tetap ada sesudah job mati; `arus monitor` menunjukkannya |
