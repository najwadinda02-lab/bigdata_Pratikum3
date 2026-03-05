import os
import sys

# 1. SETTING PENTING: Beritahu Spark untuk pakai 'python' bukan 'python3'
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession
import pandas as pd

# 2. Inisialisasi Spark
spark = SparkSession.builder \
    .appName("AnalyticsLayer") \
    .master("local[*]") \
    .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.lang=ALL-UNNAMED") \
    .getOrCreate()

print("\n--- STARTING ANALYTICS LAYER (WINDOWS FIX) ---")

try:
    # 3. Path File Hasil Cleaning
    clean_file = r"C:\bigdata_project\data\clean\cleaned_ecommerce.csv"
    
    # 4. Baca pakai Pandas (Lebih stabil untuk Windows)
    print("Membaca data dari folder clean...")
    pd_df = pd.read_csv(clean_file)
    
    # Konversi ke Spark DataFrame
    df = spark.createDataFrame(pd_df)

    # 5. Proses Analytics (Menghitung Total Revenue)
    # Ini yang akan memunculkan angka Rp284.070.070 di Power BI
    print("Memproses ringkasan data...")
    summary_df = df.groupBy("product", "category").sum("price") \
                   .withColumnRenamed("sum(price)", "total_revenue")

    # 6. Simpan ke Folder Serving
    output_dir = r"C:\bigdata_project\data\serving"
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
    
    final_output = os.path.join(output_dir, "sales_summary.csv")
    
    print("Menyimpan hasil ke folder serving...")
    # Pakai Pandas untuk simpan agar tidak perlu winutils.exe
    summary_df.toPandas().to_csv(final_output, index=False)
    
    print(f"\n✅ SUCCESS: Analytics selesai, Najwa!")
    print(f"Data final untuk Power BI ada di: {final_output}")

except Exception as e:
    print(f"\n❌ ERROR: {e}")

finally:
    spark.stop()