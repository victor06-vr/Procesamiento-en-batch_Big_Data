from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg
import matplotlib
matplotlib.use('Agg')

import matplotlib.pyplot as plt

# Crear sesión Spark
spark = SparkSession.builder \
    .appName("ProcesamientoBatch") \
    .getOrCreate()

# Cargar dataset
df = spark.read.csv(
    "/home/hadoop/datasets/supermarket_sales.csv",
    header=True,
    inferSchema=True
)

# Mostrar esquema
print("=== ESQUEMA DEL DATASET ===")
df.printSchema()

# Mostrar primeras filas
print("=== PRIMERAS FILAS ===")
df.show(5)

# Limpiar datos nulos
df_clean = df.dropna()

# Crear columna Total
df_clean = df_clean.withColumn(
    "Total",
    col("Quantity") * col("UnitPrice")
)

# Seleccionar columnas principales
df_selected = df_clean.select(
    "Country",
    "Description",
    "Quantity",
    "UnitPrice",
    "Total"
)

print("=== DATOS LIMPIOS ===")
df_selected.show(5)

# Ventas por país
sales_by_country = df_selected.groupBy("Country") \
    .agg(sum("Total").alias("Ventas_Totales"))

print("=== VENTAS POR PAÍS ===")
sales_by_country.show()

# Promedio de precios por producto
avg_price = df_selected.groupBy("Description") \
    .agg(avg("UnitPrice").alias("Precio_Promedio"))

print("=== PROMEDIO DE PRECIOS ===")
avg_price.show(10)

# Convertir resultados a pandas para graficar
sales_pd = sales_by_country.toPandas()

# Top 10 países con mayores ventas
sales_pd = sales_pd.sort_values(
    by="Ventas_Totales",
    ascending=False
).head(10)

# Crear gráfica
plt.figure(figsize=(10,6))
plt.bar(sales_pd["Country"], sales_pd["Ventas_Totales"])

plt.title("Top 10 Países por Ventas")
plt.xlabel("País")
plt.ylabel("Ventas Totales")

plt.xticks(rotation=45)

# Guardar imagen
plt.savefig("/home/hadoop/ventas_por_pais.png")

print("Imagen guardada en /home/hadoop/ventas_por_pais.png")

# Finalizar Spark
spark.stop()
