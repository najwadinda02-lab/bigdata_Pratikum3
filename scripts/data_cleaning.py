from pyspark.sql import SparkSession
import os
import pandas as pd

# 1. Inisialisasi Spark
spark = SparkSession.builder \
    .appName("DataCleaning") \
    .master("local[*]") \
    .config("spark.driver.extraJavaOptions", 
            "--add-opens=java.base/java.lang=ALL-UNNAMED " +
            "--add-opens=java.base/java.net=ALL-UNNAMED " +
            "--add-opens=java.base/java.io=ALL-UNNAMED " +
            "--add-opens=java.base/java.util=ALL-UNNAMED " +
            "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED") \
    .getOrCreate()

print("\n--- STARTING DATA CLEANING (AUTO-DETECT MODE) ---")

try:
    # 2. Cari file secara otomatis di folder raw
    raw_folder = r"C:\bigdata_project\data\raw"
    
    # Mencari file yang mengandung kata 'ecommerce'
    files = [f for f in os.listdir(raw_folder) if 'ecommerce' in f.lower()]
    
    if not files:
        raise Exception(f"Tidak ada file ecommerce di {raw_folder}")
    
    # Ambil file pertama yang ditemukan
    target_file = files[0]
    full_path = os.path.join(raw_folder, target_file)
    print(f"File ditemukan: {target_file}")

    # 3. Baca Data dengan Spark
    # Pakai format file:/// dan replace backslash agar Spark Windows aman
    spark_path = "file:///" + full_path.replace("\\", "/")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(spark_path)
    
    # 4. Proses Cleaning
    df_clean = df.dropna()
    print(f"Data diproses! Total baris: {df_clean.count()}")

    # 5. Simpan pakai Pandas (Bypass Hadoop Error)
    output_dir = r"C:\bigdata_project\data\clean"
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
    
    final_output = os.path.join(output_dir, "cleaned_ecommerce.csv")
    
    print("Menyimpan hasil ke folder clean...")
    df_clean.toPandas().to_csv(final_output, index=False)
    
    print(f"\n✅ SUCCESS: Akhirnya berhasil, Najwa!")
    print(f"File bersih ada di: {final_output}")

except Exception as e:
    print(f"\n❌ ERROR: {e}")

finally:
    spark.stop()