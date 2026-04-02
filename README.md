# Hands-On L10: Spark Streaming & Machine Learning (MLlib)

## 1. Summary
This repository demonstrates a complete, end-to-end integration of **Apache Spark Structured Streaming** with **Spark MLlib** in PySpark. The project contains machine learning pipelines that process offline historical batch data to train Linear Regression models, and then score live incoming streaming events over a TCP socket in real-time.

## 2. Project Architecture 

### Task 4: Real-Time Fare Prediction
This architecture relies on a continuous record-by-record structured streaming design:
* **Offline Training Phase**: Reads raw taxi trip files (`training-dataset.csv`), explicitly casts features to Double types, and uses `VectorAssembler` to vectorize `distance_km`. It trains a `LinearRegression` model using actual `fare_amount` values and persists the resulting algorithm to `models/fare_model`.
* **Streaming Inference Phase**: The application loads the previously saved ML model and sequentially bounds to the JSON socket stream. Passing the livestream through the exact same `VectorAssembler`, it emits predictions. Finally, we evaluate the real-time prediction accuracy by calculating a `deviation` column (absolute difference between actual and expected fares), flushing standard micro-batches to the console.

### Task 5: Time-Window Based Fare Trend Prediction
This architecture groups high-velocity telemetry data using aggregate tumbling and sliding windows:
* **Offline Training Phase**: Groups historical records into explicit `5-minute` tumbling windows predicting the `avg_fare`. To achieve accurate temporal features, we use SQL expressions to extract the pure `hour` and `minute` directly from the bounded window start time. The algorithm trains these time-based vectors using `LinearRegression` and saves the artifact to `models/fare_trend_model_v2`.
* **Streaming Inference Phase**: Binds to the TCP socket stream but processes the data into live explicit `5-minute` structured processing windows configured with a `1-minute` sliding interval and a `1-minute` late-arrival event-time watermark. Sliding streaming aggregations append mapping predictions as time advances past the sliding watermark constraints.

---

## 3. Output Screenshots

### Task 4 Output (Real-time Record Inferencing)
*Because Task 4 uses row-to-row ML inference without watermarks, batches print instantly as records are fetched from the stream:*
```text
-------------------------------------------
Batch: 1
-------------------------------------------
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+
|trip_id                             |driver_id|distance_km|fare_amount|predicted_fare   |deviation        |
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+
|d654159d-a562-4eb6-bd86-3bac4dce2bee|81       |48.96      |138.24     |86.11439697894707|52.12560302105294|
|4b2869e4-4348-43e4-ab83-538ce55933bd|42       |9.1        |19.18      |95.91254519039427|76.73254519039426|
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+
```

### Task 5 Output (Time-Window Aggregate Inferencing)
*Because Task 5 aggregates using a 5-minute sliding window and 1-minute watermark, PySpark delays the appended outputs until the watermark duration is met, after which it flushes explicit window batches:*
```text
[Training Phase] Training new model with feature engineering using training-dataset.csv...
[Model Saved] -> models/fare_trend_model_v2

[Inference Phase] Starting real-time trend prediction stream...
-------------------------------------------
Batch: 1
-------------------------------------------
+-------------------+-------------------+------------------+-----------------------+
|window_start       |window_end         |avg_fare          |predicted_next_avg_fare|
+-------------------+-------------------+------------------+-----------------------+
|2026-03-31 13:40:00|2026-03-31 13:45:00|84.215            |81.671                 |
|2026-03-31 13:41:00|2026-03-31 13:46:00|76.992            |78.434                 |
+-------------------+-------------------+------------------+-----------------------+
```

---

## 4. How to Run This

### Pre-Requisites (Windows Environments)
If executing this via a local Windows PySpark runtime, specific Java overhead configurations are already handled in the codebase:
- `os.environ["JAVA_HOME"]`: PySpark natively requires Java 11 / Java 17; otherwise Java >23 throws `getSubject` exceptions.
- `os.environ["HADOOP_HOME"]`: Bound to `C:\hadoop` so that Windows hooks locally locate `winutils.exe` / `hadoop.dll`, resolving IO Exceptions when `spark.write` persists the generated models.

### Execution Steps
1. **Start the Master Data Generator:**
   Initialize the Python socket server to begin streaming endless ride-share telemetry over Port 9999:
   ```bash
   python data_generator.py
   ```

2. **Execute Streaming PySpark Applications:**
   In secondary terminal instances, invoke the structured streaming task pipelines:
   ```bash
   python task4.py
   ```
   **OR**
   ```bash
   python task5.py
   ```
