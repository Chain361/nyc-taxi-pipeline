# NYC TLC Trip-Type Lakehouse — Submission 2

**โจทย์:** ครึ่งปีแรก 2024 (ม.ค.–มิ.ย.) รถประเภทไหนถูกใช้มากที่สุด — `yellow`, `green`, `fhv`, `hvfhv`

**คำตอบ:** **HVFHV (Uber/Lyft) ~81% ของเที่ยวทั้งหมด** · ถ้านับเฉพาะแท็กซี่ (แบบ S1) **yellow 98%**

**Dashboard:** https://nyc-taxi-pipeline-d2lybexmuy8gf8dsgmzbha.streamlit.app/

**Stack:** S3 · Glue (Python shell + Spark) · Iceberg · Step Functions · Athena · CloudFormation · Streamlit

### สารบัญตามเกณฑ์

| เกณฑ์ (คะแนน)                         | ดูที่                                                                      |
| ------------------------------------- | -------------------------------------------------------------------------- |
| เตรียม จัดการ จัดเก็บข้อมูล (20)      | [§1 ข้อมูล](#1-ข้อมูลที่ใช้), [§2 Pipeline](#2-pipeline)                   |
| เชื่อมหลายแหล่ง + curated output (20) | [§2 Pipeline](#2-pipeline), [§6 ตัวอย่างข้อมูล](#6-ตัวอย่างข้อมูลพร้อมใช้) |
| รันซ้ำ / อัปเดตข้อมูลใหม่ได้ (15)     | [§4 หลักฐานการรัน](#4-หลักฐานการรัน)                                       |
| Data quality + หลักฐานการทำงาน (15)   | [§4](#4-หลักฐานการรัน), [§5 DQ](#5-ผลตรวจคุณภาพข้อมูล)                     |
| บูรณาการ/ประมวลผลเป็นตัวชี้วัด (15)   | [§7 ผลวิเคราะห์](#7-ผลวิเคราะห์-h1h5)                                      |
| นำเสนอเข้าใจง่าย ตรวจย้อนกลับได้ (15) | [§7](#7-ผลวิเคราะห์-h1h5) (ทุกตัวเลขลิงก์ไป CSV + SQL), Dashboard          |

---

## 1. ข้อมูลที่ใช้

| แหล่ง                 | รูปแบบ                        | ที่มา                                                                                               |
| --------------------- | ----------------------------- | --------------------------------------------------------------------------------------------------- |
| Trip records 4 ประเภท | Parquet (1 ไฟล์/ประเภท/เดือน) | `https://d37ci6vzurychx.cloudfront.net/trip-data/{yellow,green,fhv,fhvhv}_tripdata_YYYY-MM.parquet` |
| Taxi zone lookup      | CSV                           | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`                                   |
| ขอบเขตโซน (แผนที่)    | GeoJSON                       | NYC Open Data "NYC Taxi Zones" (`8meu-9t5y`)                                                        |
| Data dictionary       | PDF                           | `data_dictionary_trip_records_*.pdf` ใน repo                                                        |

**นิยาม:** "ถูกใช้มากที่สุด" = จำนวนเที่ยว (แถวที่ผ่าน DQ) · แสดงผล 2 มุม: **taxi-only** (yellow+green เหมือน S1) และ **all types** เพราะตามกฎหมาย FHV/HVFHV ไม่ใช่แท็กซี่

**ขอบเขต:** pipeline รองรับทุกเดือนตั้งแต่ **ม.ค. 2011** (เดือนแรกที่ไฟล์ yellow มีเลขโซน) แต่คำตอบใน README นี้ใช้เฉพาะ **H1 2024** เพราะงบ/เวลา Learner Lab

**ความหมายเปลี่ยนตามยุค:** ก่อน **ก.พ. 2019** ยอด Uber/Lyft รวมอยู่ใน `fhv` ตั้งแต่เดือนนั้นแยกออกไปเป็น `hvfhv` กราฟระยะยาวจึงมีรอยกระโดดที่ไม่ได้แปลว่าคนเลิกใช้ ถ้าจะเทียบข้ามยุคให้ใช้ `fhv + hvfhv`

| ประเภท | 2019-01 (แถวดิบ) | 2019-02 (แถวดิบ) |
| ------ | ---------------: | ---------------: |
| fhv    |       23,159,064 |        1,707,650 |
| hvfhv  |                – |       20,159,102 |

<details>
<summary>การจับคู่คอลัมน์ของแต่ละประเภท → schema กลาง (กดเพื่อดู)</summary>

นิยามเป็นข้อมูลใน [`src/lib/taxi_types.py`](src/lib/taxi_types.py) เทียบชื่อแบบไม่สนตัวพิมพ์

| คอลัมน์กลาง          | yellow                  | green                   | fhv                    | hvfhv                     |
| -------------------- | ----------------------- | ----------------------- | ---------------------- | ------------------------- |
| `operator`           | `VendorID`              | `VendorID`              | `dispatching_base_num` | `hvfhs_license_num`       |
| `pickup_datetime`    | `tpep_pickup_datetime`  | `lpep_pickup_datetime`  | `pickup_datetime`      | `pickup_datetime`         |
| `dropoff_datetime`   | `tpep_dropoff_datetime` | `lpep_dropoff_datetime` | `dropOff_datetime`     | `dropoff_datetime`        |
| `pickup_location_id` | `PULocationID`          | `PULocationID`          | `PUlocationID`         | `PULocationID`            |
| `is_shared`          | false                   | false                   | `SR_Flag = 1`          | `shared_match_flag = 'Y'` |
| `trip_distance`      | `trip_distance`         | `trip_distance`         | –                      | `trip_miles`              |
| `tip_amount`         | `tip_amount`            | `tip_amount`            | –                      | `tips`                    |
| `tolls`              | `tolls_amount`          | `tolls_amount`          | –                      | `tolls`                   |
| `fare_amount`        | `fare_amount`           | `fare_amount`           | –                      | –                         |
| `base_passenger_fare` | –                      | –                       | –                      | `base_passenger_fare`     |

`fare_amount` กับ `base_passenger_fare` **ไม่รวมกัน** เพราะนิยามต่างกัน: อันแรกคือค่ามิเตอร์ตามเวลาและระยะทาง อันหลังคือค่าโดยสารตั้งต้นของแอปก่อนค่าผ่านทาง ทิป ภาษี และค่าธรรมเนียม · ทิปของ yellow/green ไม่รวมทิปเงินสด จึงเทียบกับ hvfhv ตรงๆ ไม่ได้

</details>

## 2. Pipeline

```mermaid
flowchart LR
  subgraph Sources
    TLC[TLC parquet x4 types]
    CSV[taxi_zone_lookup.csv]
    GEO[taxi_zones GeoJSON]
  end
  subgraph SFN[Step Functions: nyc-taxi-pipeline]
    direction LR
    P[plan<br/>Lambda] -- มีงานค้าง --> R[reference_files<br/>Lambda] --> MAP
    subgraph MAP[Map over months]
      I[ingest] --> S[bronze_to_silver] --> G[silver_to_gold]
    end
    R -. โหลดไม่ได้: เตือนแล้วทำต่อ .-> SNS[SNS email]
    MAP -. เดือนที่พัง .-> SNS
    MAP --> PUB[dashboard_files<br/>Lambda]
    P -- ไม่มีงานค้าง --> PUB
  end
  TLC -. HEAD: มีไฟล์ไหม .-> P
  DQ -. type ไหน PASS แล้ว .-> P
  TLC --> I
  CSV & GEO --> R
  I --> B[(Bronze S3<br/>raw + manifest)]
  B --> S
  S --> SV[(Silver Iceberg<br/>trips_clean)]
  S --> DQ[(dq_reports JSON)]
  SV --> G --> GF[(Gold Iceberg<br/>fact_trips_hourly)]
  DQ -. เทียบยอด .-> G
  R --> DZ[(Bronze S3<br/>lookup CSV = dim_zone<br/>GeoJSON)]
  GF --> V[view<br/>fact_zone_month]
  GF -- ยอดสรุป --> PUB --> DB[(S3 สาธารณะ<br/>เฉพาะไฟล์สรุป)] --> APP[Streamlit]
  GF & V & DZ & DQ --> ATH[Athena sql/] --> SM[samples/*.csv<br/>หลักฐาน H1 2024]
  SM -. ใช้แทนเมื่อ S3 ล่ม .-> APP
```

| Layer  | ตาราง / ที่เก็บ                                                   | ทำอะไร                                                               |
| ------ | ----------------------------------------------------------------- | -------------------------------------------------------------------- |
| Bronze | `s3://<bucket>/bronze/taxi_type=/year=/month=/` + `manifest/` | ไฟล์ดิบไม่แก้ + จำนวนแถวจาก parquet footer (ใช้กระทบยอด)             |
| Silver | `nyc_taxi.trips_clean` (Iceberg, partition `month, taxi_type`)    | รวม 4 ประเภทเป็น schema เดียว + ตรวจ DQ                              |
| Gold   | `nyc_taxi.fact_trips_hourly` (Iceberg, partition `year_month`)    | จำนวนเที่ยว/เที่ยว shared ต่อ ชั่วโมง × ประเภท × โซน                 |
| Gold   | `nyc_taxi.fact_zone_month` (Athena view)                          | รวมยอดจากตารางรายชั่วโมงเป็น เดือน × ประเภท × โซน                    |
| อ้างอิง | `nyc_taxi.dim_zone` (external table ชี้ไปที่ `bronze/lookup/`)     | ชื่อโซน/borough จาก CSV ของ TLC โดยตรง                               |

- **ทีละเดือน + idempotent:** ทุก job รับ `--YEAR_MONTH` และเขียนทับเฉพาะ partition เดือนนั้น (`overwritePartitions`) → รันซ้ำผลเท่าเดิม
- **วางแผนก่อนรัน** ([`plan.py`](src/lib/plan.py)): แต่ละเดือน × ประเภท ดูว่ามี DQ report ที่ PASS แล้วหรือยัง และ TLC มีไฟล์ไหม แล้วส่งต่อเฉพาะที่ขาด · รอบรายเดือน, การเก็บตก และ backfill ใช้ทางเดียวกัน · ไม่มีงานค้าง → จบเป็น `Succeeded` โดยไม่เปิด Glue (อัปเดตแค่ไฟล์ของ dashboard)
- **เดือนถือว่าเสร็จเมื่อถึง Gold:** Silver วาง `manifest/year_month=/gold_pending.json` ก่อนเขียน และ Gold ลบเมื่อเขียนเสร็จและยอดตรงกับ DQ report ถ้าไฟล์นี้ค้างอยู่ รอบถัดไปจะโหลดเดือนนั้นใหม่แม้ DQ report จะ PASS
- **Gold ตรวจยอดตัวเอง:** ผลรวม `trips` ต่อประเภทต้องเท่ากับ `written_rows` ใน DQ report ที่ PASS ไม่อย่างนั้น job ล้ม · ประเภทที่ report เป็น FAIL หรือไม่มี report จะไม่ถูกเทียบ (report นั้นไม่ได้บอกว่าใน Silver มีอะไรอยู่) แค่บันทึกใน log และรอบถัดไปที่ครอบคลุมเดือนนั้นจะโหลดประเภทนั้นใหม่
- **ไฟล์อ้างอิงแยกจากข้อมูลเที่ยว** ([`reference_files.py`](src/lib/reference_files.py)): โหลด zone lookup และ GeoJSON ครั้งเดียวต่อรอบ ถ้าล้มจะใช้ไฟล์เดิม ส่ง SNS เตือน แล้วโหลดข้อมูลเที่ยวต่อ
- **ล้มเหลว:** retry 2 ครั้ง → เดือนที่พังไม่หยุดเดือนอื่น → จบรอบแล้ว SNS แจ้งรายชื่อเดือนที่พังพร้อมสาเหตุ และ execution เป็น `Failed` · รอบถัดไปจะเก็บตกให้เอง
- **Dashboard อัปเดตเองหลังทุกรอบ** ([`dashboard_files.py`](src/lib/dashboard_files.py)): สรุปยอดจาก Gold เป็นไฟล์เล็กๆ ลง bucket `<bucket>-dashboard` แล้ว Streamlit โหลดใหม่ทุก 3 นาที ข้อมูลใหม่จึงขึ้นหน้าเว็บภายในราว 7 นาทีหลังโหลดเดือนเสร็จ · bucket นี้**เปิดให้ทุกคนอ่านได้** จึงเก็บแค่ยอดรวม ห้ามใส่ข้อมูลรายเที่ยว · ทำทุกรอบแม้ไม่มีเดือนใหม่ ถ้าล้มจะส่ง SNS เตือน ข้อมูลเที่ยวไม่กระทบ และรอบถัดไปจะซ่อมให้เอง
- **EventBridge รายเดือน** เตรียมไว้ (ปิดอยู่) เก็บทุกไฟล์ที่ขาดใน 12 เดือนล่าสุด

**เวลาเป็นเวลานิวยอร์ก:** `pickup_datetime`, `dropoff_datetime` และ `pickup_hour` คือเวลาตามนาฬิกาในนิวยอร์ก แม้ Athena จะแสดงเป็น `UTC` **ห้ามแปลงเขตเวลาซ้ำ** ใช้ `hour(pickup_hour)` ได้ตรงๆ (ตัวอย่าง: [`q_hour_of_day.sql`](sql/q_hour_of_day.sql)) · คืนปรับเวลาเดือน พ.ย. ชั่วโมง 01:00 เกิดขึ้นสองรอบ แถว 01:00 ของคืนนั้นจึงรวมเวลาจริงสองชั่วโมงไว้ด้วยกัน

<details>
<summary>โครงสร้าง repo</summary>

```
infra/          template.yaml (CloudFormation), deploy.sh, teardown.sh
orchestration/  state_machine.json
src/lib/        taxi_types.py (column map + กฎ DQ), job_utils.py, lake.py
                plan.py, reference_files.py, dashboard_files.py (Lambda 3 ตัว ใช้โค้ดในโฟลเดอร์นี้ร่วมกัน)
src/ingestion/  ingest.py
src/transform/  bronze_to_silver.py, silver_to_gold.py
sql/            ddl.sql, q_h1..q_h5.sql, q_hour_of_day.sql, q_dq_summary.sql, q_iceberg_snapshots.sql, ...
scripts/        export_samples.py (Athena → samples/)
samples/        ผลที่ export + taxi_zones.geojson
app/            streamlit_app.py (อ่านไฟล์สรุปสาธารณะบน S3 ไม่ต้องมี credential, สำรองด้วย samples/)
docs/evidence/  ภาพหน้าจอการรัน
tests/          test_mapping.py, test_plan.py, test_state_machine.py, test_export_samples.py, test_dashboard_files.py (Python ล้วน), test_app.py (ต้องมี Streamlit), test_spark_rules.py (local Spark + Iceberg)
.github/        CI: ruff + pytest บน Python 3.9 / 3.10 + Spark 3.3, test ของ dashboard, cfn-lint
```

</details>

## 3. ติดตั้งและรัน

ต้องมี: AWS Academy Learner Lab (`us-east-1`), AWS CLI v2, bash (Git Bash บน Windows), Python ≥ 3.11

**ดูผลอย่างเดียว (ไม่ต้องมี AWS)**

```bash
pip install -r requirements.txt
```

```bash
streamlit run app/streamlit_app.py
```

```bash
ruff check . && python -m pytest tests
```

Dashboard อ่านไฟล์ของ stack ที่ตั้งไว้ใน `DATA_URL` ([`streamlit_app.py`](app/streamlit_app.py)) ถ้าใช้ stack อื่น ให้ตั้ง `DASHBOARD_DATA_URL` เป็นค่า output `DashboardDataUrl` · ถ้าโหลดไม่ได้ หน้าเว็บจะเตือนและแสดงข้อมูล H1 2024 จาก `samples/`

test ของ Spark (`tests/test_spark_rules.py`) จะ skip ถ้าไม่มี pyspark ให้รันใน venv แยกที่ตรงกับ Glue 4.0 (Python 3.10 + Spark 3.3) ต้องมี Java 8/11/17 และตั้ง `JAVA_HOME` ไว้ CI รันชุดเดียวกันนี้ให้ทุก PR (รอบแรกจะโหลด Iceberg jar จาก Maven)

| ไฟล์ | ใช้กับ |
| --- | --- |
| `requirements.txt` | venv หลักบนเครื่อง (เครื่องมือ, dashboard, test ที่ไม่ใช้ Spark) |
| `requirements-spark.txt` | `.venv-spark` และ CI (Python 3.9/3.10 + `pyspark==3.3.4`) |

```bash
uv venv .venv-spark --python 3.10 && uv pip install --python .venv-spark -r requirements-spark.txt
```

```bash
.venv-spark/Scripts/python -m pytest tests
```

**รัน pipeline เต็ม**

1. ทุก session ของ Lab: วาง credentials จากหน้า AWS Details ลง `~/.aws/credentials` (ห้ามใส่ใน `.env` หรือ env — token เก่าจะถูกใช้ก่อน) · ครั้งแรกครั้งเดียว: ใส่ `ALERT_EMAIL=<you@example.com>` ใน `.env` (git ignore อยู่แล้ว)

   ค่าอื่นๆ [`infra/env.sh`](infra/env.sh) ตั้งให้เองจาก account: `BUCKET=nyc-taxi-lake-<account>`, `ATHENA_BUCKET=nyc-taxi-athena-<account>`, `LAB_ROLE_ARN` = LabRole ของ account นั้น (ย้าย Lab ไม่ต้องตั้งชื่อใหม่ · จะใช้ค่าอื่นให้ใส่ใน `.env`) · ถ้าจะใช้ `$BUCKET` ใน shell ตัวเอง (เช่นข้อ 4):

```bash
source infra/env.sh
```

2. Deploy (stack + upload `src/`) แล้วกดยืนยันอีเมล SNS (อย่า deploy ขณะมี execution รันอยู่):

```bash
infra/deploy.sh
```

```bash
export SFN_ARN=$(aws cloudformation describe-stacks --stack-name nyc-taxi-pipeline --query "Stacks[0].Outputs[?OutputKey=='StateMachineArn'].OutputValue" --output text)
```

3. โหลด H1 2024 เฉพาะส่วนที่ยังขาด:

```bash
aws stepfunctions start-execution --state-machine-arn "$SFN_ARN" --input '{"start_month":"2024-01","end_month":"2024-06"}'
```

| input | ผล |
| --- | --- |
| `{"start_month":"2024-01","end_month":"2024-06"}` | โหลดเฉพาะเดือน/ประเภทที่ขาดในช่วงนี้ (ไม่ใส่ `end_month` = ถึงเดือนปัจจุบัน) |
| `{}` | เหมือนด้านบน สำหรับ 12 เดือนล่าสุด |
| `{"months":["2024-05"]}` | โหลดเดือนที่ระบุใหม่ แม้เคยโหลดแล้ว · ถ้าไม่มีไฟล์ต้นทางเลยจะ error |
| เพิ่ม `"taxi_types":["green"]` | จำกัดประเภท ใช้ได้กับทุกแบบ (ค่าเริ่มต้นคือทั้ง 4 ประเภท) |

โหลดย้อนหลังให้แบ่งรันครั้งละราว 1 ปี เพราะ TLC บล็อก IP ที่ขอไฟล์ถี่เกินไป

4. สร้างตาราง `dq_reports`, `dim_zone` และ view `fact_zone_month` ตาม [`sql/ddl.sql`](sql/ddl.sql) แล้ว export ผลจาก Athena → `samples/` (ต้องทำหลังข้อ 3 เพราะ view อ่านตารางที่ Gold job สร้าง):

```bash
python scripts/export_samples.py --bucket "$BUCKET" --athena-results-bucket "$ATHENA_BUCKET"
```

เลือกช่วงเดือนอื่นได้ด้วย `--from 2023-11 --to 2024-03` (ค่าเริ่มต้นคือ 2024-01 ถึง 2024-06) ผลจะ**เขียนทับ** `samples/` ซึ่ง README ใช้ตอบเรื่อง H1 2024 และ dashboard ใช้เป็นข้อมูลสำรอง · ถ้ารัน `sql/q_*.sql` ใน Athena เอง ให้แทน `<FROM>` และ `<TO>` ด้วยเดือน เช่น `2024-01`

5. ลบ resource:

```bash
infra/teardown.sh
```

## 4. หลักฐานการรัน

**รันจริง:** execution `dea9a917-41af-41a4-938a-7afe780efe29` · 6 เดือน × 4 ประเภท · **Succeeded** · 15 พ.ย. 2026 17:43–17:57 (14 นาที)

![Step Functions execution ที่สำเร็จ](docs/evidence/หลักฐานการรัน%20step%20function%201.png)

**รันซ้ำ (idempotency):** รัน 2024-05 ซ้ำตอน 21:04

- CloudWatch `[DQ]` yellow 2024-05 ทั้งสองรอบ `run_id` ต่างกันแต่ตัวเลขเท่ากันทุกช่อง (footer 3,723,833 · written 3,662,517 · reject 1.65%)
- Iceberg snapshot รอบสองเป็น `overwrite` **ลบ 25,780,005 / เพิ่ม 25,780,005 แถว** = ยอด พ.ค. ทั้งเดือนพอดี → แทนที่ ไม่ได้ต่อท้ายซ้ำ

![Iceberg snapshots](docs/evidence/Iceberg%20results.png)

| หลักฐานเพิ่มเติม                   | ไฟล์                                                                                                   |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------ |
| input/output ของ execution         | [`step function 2.png`](docs/evidence/หลักฐานการรัน%20step%20function%202.png)                         |
| CloudWatch `[DQ]` 2024-05 (รอบแรก) | [`cloudwatch log 2024-05 (1–4)`](docs/evidence/cloudwatch%20log%202024-05%20%281%29.png)               |
| CloudWatch `[DQ]` 2024-05 (รันซ้ำ) | [`cloudwatch log 2024-05 rerun (1–4)`](docs/evidence/cloudwatch%20log%202024-05%20rerun%20%281%29.png) |

## 5. ผลตรวจคุณภาพข้อมูล

กฎอยู่ใน [`src/lib/taxi_types.py`](src/lib/taxi_types.py) · **reject** = ตัดออกจาก Silver · **flag** = เก็บไว้แต่นับในรายงาน · กฎที่ใช้กับประเภทนั้นไม่ได้รายงานเป็น `null` (ไม่ใช่ 0)

| กฎ                        | ชนิด   | ใช้กับ               |
| ------------------------- | ------ | -------------------- |
| `out_of_month`            | reject | ทุกประเภท            |
| `dropoff_before_pickup`   | reject | ทุกประเภท            |
| `negative_amount`         | reject | yellow, green, hvfhv |
| `negative_distance`       | reject | yellow, green, hvfhv |
| `passenger_count_invalid` | flag   | yellow, green        |
| `pickup_location_null`    | flag   | ทุกประเภท            |
| `dropoff_missing`         | flag   | ทุกประเภท            |
| `shared`                  | flag   | fhv, hvfhv           |

**คืนปรับเวลา:** เวลาใน TLC เป็นเวลานิวยอร์กและไม่บอก offset คืนวันอาทิตย์แรกของ พ.ย. นาฬิกาย้อนจาก 02:00 เป็น 01:00 เที่ยวปกติจึงอาจมีเวลาลงก่อนเวลาขึ้นได้ `dropoff_before_pickup` จึงไม่ใช้เมื่อทั้งสองเวลาอยู่ในช่วง 01:00–02:00 ของคืนนั้น (ข้อจำกัด: แถวที่ผิดจริงในชั่วโมงนั้นจะผ่านด้วย)

**เวลาลงปลอมใน fhv ยุคแรก:** ไฟล์ fhv ถึง 2017-05 ใส่ `1989-01-01 00:00:00` แทนเวลาลงที่ไม่มีเกือบทุกแถว Silver แปลงค่านี้เป็น `null` แถวจึงไม่ถูก reject และนับไว้ใน `dropoff_missing` (รายงานที่สร้างก่อนมีกฎนี้จะเป็น `null`)

**ยอดเงินติดลบ:** `negative_amount` ดู `total_amount` ของ yellow/green และ `base_passenger_fare` ของ hvfhv · ไม่ใช้ `fare_amount` เพราะเที่ยว Flex Fare (`payment_type = 0`) บางเที่ยวมีค่าโดยสารติดลบทั้งที่ยอดรวมไม่ติดลบและระยะทางปกติ ใน 2025-09 มีแถวแบบนี้อย่างน้อย 4% ของ yellow

**Gate:** ประเภทนั้นของเดือนนั้นได้ FAIL เมื่อเข้าข้อใดข้อหนึ่ง

- จำนวนแถวที่อ่านได้ไม่เท่ากับ parquet footer พอดี (`footer_match = false`) เช่น มีไฟล์เกินในโฟลเดอร์หรืออ่านได้ไม่ครบ
- คอลัมน์ที่ควรมีหายไปจากไฟล์ ชื่อที่หายอยู่ใน `missing_columns` · ยกเว้น `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee` ที่มีเฉพาะบางยุค (บันทึกไว้แต่ไม่ทำให้ FAIL)
- `written_rows == 0` หรือ `reject_rate > 10%`

ตรวจและเขียนแยกทีละประเภท ประเภทที่ FAIL ไม่ลง Silver แต่ประเภทอื่นของเดือนนั้นลง Silver และ Gold ตามปกติ เดือนนั้นยังนับว่าพัง (SNS + execution `Failed`) และรอบถัดไปจะลองเฉพาะประเภทที่ขาด · รายงาน PASS เขียนหลังลง Silver สำเร็จเท่านั้น จึงไม่มีรายงาน PASS ที่ไม่มีข้อมูล

**เพิ่มคอลัมน์:** เพิ่มใน `CANONICAL_COLUMNS` ได้เลย job จะ `ALTER TABLE ... ADD COLUMNS` ให้ตารางเดิมเอง แถวเก่าเป็น `null` จนกว่าจะโหลดเดือนนั้นใหม่ · **เอาคอลัมน์ออก:** ต้องสั่ง `ALTER TABLE nyc_taxi.trips_clean DROP COLUMN <ชื่อ>` ใน Athena เองก่อนรันรอบถัดไป ไม่อย่างนั้นการเขียนลง Silver จะล้ม

**ผล H1 2024** — [`dq_summary.csv`](samples/dq_summary.csv), [`answer_h4.csv`](samples/answer_h4.csv): ผ่านครบ **24/24** (เดือน × ประเภท) และยอด Gold = Silver ทุกชุด

| ประเภท | แถวดิบ (footer) |   ลง Silver | reject | ข้อสังเกต                                                |
| ------ | --------------: | ----------: | -----: | -------------------------------------------------------- |
| yellow |      20,332,093 |  20,009,098 |  1.59% | ส่วนใหญ่ `negative_amount`                               |
| green  |         339,807 |     338,249 |  0.46% |                                                          |
| fhv    |       8,119,228 |   8,119,228 |  0.00% | `pickup_location_null` ~78% (ยังนับยอด แต่ไม่ขึ้นแผนที่) |
| hvfhv  |     120,864,668 | 120,853,735 |  0.01% | shared 1.6M เที่ยว                                       |

## 6. ตัวอย่างข้อมูลพร้อมใช้

ทุกไฟล์ใน [`samples/`](samples/) export จาก Athena ด้วย `scripts/export_samples.py` ใช้เป็นหลักฐานของ H1 2024 และเป็นข้อมูลสำรองของ Dashboard

| ไฟล์                                                     | คืออะไร                                 | SQL                         |
| -------------------------------------------------------- | --------------------------------------- | --------------------------- |
| [`silver_sample_100.csv`](samples/silver_sample_100.csv) | 100 แถวจาก Silver (schema รวม 4 ประเภท) | `sql/q_silver_sample.sql`   |
| [`fact_zone_month.csv`](samples/fact_zone_month.csv)     | Gold: เดือน × ประเภท × โซน → trips      | —                           |
| [`dq_summary.csv`](samples/dq_summary.csv)               | สรุป DQ ต่อประเภท                       | `sql/q_dq_summary.sql`      |
| `answer_h1.csv` … `answer_h5.csv`                        | คำตอบแต่ละสมมติฐาน                      | `sql/q_h1.sql` … `q_h5.sql` |

## 7. ผลวิเคราะห์ (H1–H5)

**คำถามหลัก** — [`answer_h1.csv`](samples/answer_h1.csv)

| อันดับ | All types |      เที่ยว | สัดส่วน | Taxi only  |     เที่ยว | สัดส่วน |
| ------ | --------- | ----------: | ------: | ---------- | ---------: | ------: |
| 1      | **hvfhv** | 120,853,735 |  80.94% | **yellow** | 20,009,098 |  98.34% |
| 2      | yellow    |  20,009,098 |  13.40% | green      |    338,249 |   1.66% |
| 3      | fhv       |   8,119,228 |   5.44% |            |            |         |
| 4      | green     |     338,249 |   0.23% |            |            |         |

| #   | สมมติฐาน                         | ผล                                                                                                     | ไฟล์                                          |
| --- | -------------------------------- | ------------------------------------------------------------------------------------------------------ | --------------------------------------------- |
| H1  | มีประเภทหนึ่งนำในยอดรวม          | ✅ hvfhv                                                                                               | [`answer_h1`](samples/answer_h1.csv)          |
| H2  | ผู้นำเป็นประเภทเดิมทุกเดือน      | ✅ hvfhv นำครบ 6 เดือน (19.4–21.3M/เดือน), taxi-only yellow นำครบ 6 เดือน                              | [`answer_h2`](samples/answer_h2.csv)          |
| H3  | คำตอบไม่เปลี่ยนเมื่อเปลี่ยนนิยาม | ✅ ทั้ง 4 แบบ (taxi-only/all × รวม/ไม่รวม shared) อันดับเดิม                                           | [`answer_h3`](samples/answer_h3.csv)          |
| H4  | กฎ DQ ไม่ทำให้คำตอบเพี้ยน        | ✅ reject สูงสุด 1.59% เล็กกว่าช่องห่างระหว่างอันดับมาก                                                | [`answer_h4`](samples/answer_h4.csv)          |
| H5  | ผู้นำต่างกันตามพื้นที่           | ⚠️ เล็กน้อย — hvfhv นำ 259/263 โซน ยกเว้น Central Park, Unknown (yellow) และ Newark, Outside NYC (fhv) | [`answer_h5`](samples/answer_h5.csv) + แผนที่ |

## 8. การตัดสินใจในการออกแบบ

1. **Iceberg แทน Hive parquet** — commit แบบ atomic ไม่ต้อง `MSCK REPAIR` และ snapshot ใช้พิสูจน์การรันซ้ำได้ (§4)
2. **ประมวลผลทีละเดือน + กรอง pickup นอกเดือนทิ้ง** — `overwritePartitions` ทำให้รันซ้ำได้ และ session Learner Lab มี 4 ชม. จึงต้องแบ่งรันต่อจากที่ค้างได้ ถ้าไม่กรอง เที่ยวข้ามเดือนในไฟล์ ก.พ. จะไปเขียนทับข้อมูลเดือน ม.ค.
3. **DQ แบบ reject/flag + รายงาน แทนการกรองทิ้งเงียบๆ** — S1 กรอง `passenger_count > 0` ทำให้ yellow หายไป ~2.2M เที่ยวโดยไม่รู้ตัว ตอนนี้ทุกแถวที่ถูกตัดมีตัวเลขในรายงานและมี gate ให้ job fail
4. **วัดด้วยจำนวนเที่ยว และ Gold เก็บแค่ `trips`/`shared_trips`** — ค่าโดยสารแต่ละประเภทนิยามไม่เหมือนกัน (fhv ไม่มีเลย) จึงเทียบรายได้ไม่ได้ ตัด KPI ที่ไม่ได้ใช้ตอบคำถามออก
5. **CloudFormation + Streamlit อ่านไฟล์สรุปสาธารณะ** — deploy/teardown ได้ด้วยคำสั่งเดียว และ dashboard ไม่ต้องเก็บ AWS credential (ของ Learner Lab หมดอายุทุก session) ถ้าไม่มี AWS ก็ยังเปิดดู H1 2024 จาก `samples/` ได้

## 9. Submission 1 → 2

| ด้าน          | S1                                          | S2                                                |
| ------------- | ------------------------------------------- | ------------------------------------------------- |
| ขอบเขต        | yellow + green                              | 4 ประเภท, รองรับทุกเดือนตั้งแต่ ม.ค. 2011         |
| Ingest        | hardcode, HTTP error แต่ exit 0             | args ทั้งหมด, error → non-zero, manifest จำนวนแถว |
| Schema        | glob หลายเดือน, บั๊ก `airport_fee` ตัวพิมพ์ | column map ต่อประเภท ไม่สนตัวพิมพ์                |
| DQ            | กรองทิ้งเงียบๆ                              | reject/flag + รายงาน + gate                       |
| จัดเก็บ       | parquet เขียนทับทั้งตาราง                   | Iceberg เขียนทับทีละเดือน                         |
| Orchestration | 2 job + MSCK REPAIR                         | Step Functions Map, retry, SNS, schedule          |
| Infra         | กดใน console                                | CloudFormation                                    |
| นำเสนอ        | กราฟใน notebook                             | SQL ต่อสมมติฐาน + CSV + แผนที่ Streamlit          |

## 10. ข้อจำกัด

- **รันจริงแค่ H1 2024** — backfill ตั้งแต่ 2019 (~90 เดือน) ประเมิน 7–10 ชม. Glue / $30–50 เกินงบ Learner Lab (โค้ดรองรับแล้ว เลือกช่วงเดือนตอน export ด้วย `--from` / `--to`)
- **ก่อน ก.พ. 2019 เทียบแยก fhv/hvfhv ไม่ได้** — Uber/Lyft รวมอยู่ใน fhv (ดู §1) · yellow 2009–2010 ใช้ lat/lon แทน zone ID จึงไม่รองรับ
- **1 แถวมีความหมายไม่เท่ากัน** — แท็กซี่ = 1 เที่ยวมิเตอร์, FHV/HVFHV = 1 การจอง
- **`SR_Flag` ของ Lyft เกินจริง** — `shared_trips` ของ fhv จึงเป็นค่าสูงสุด ไม่ใช่ค่าจริง
- **fhv ~78% ไม่มีโซนต้นทาง** — นับในยอดแต่ไม่อยู่บนแผนที่ H5
- ยังไม่มี Iceberg maintenance (compaction, expire snapshots) · Learner Lab จำกัด LabRole / 4 ชม. / งบ

## 11. Learning Reflection

งานนี้ทำให้เข้าใจว่า data pipeline ไม่ได้จบที่การโหลดข้อมูลให้ได้ แต่ต้องคิดถึง lifecycle ทั้งเส้น ตั้งแต่ข้อมูลเข้ามา เก็บเป็นรูปแบบอะไร ใช้ compute แบบไหน และไปจบที่ใคร ทำไมต้อง Orchestrate
