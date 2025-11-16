Objetivo del Proyecto
El objetivo principal de este proyecto es construir un pipeline ETL (Extracción, Transformación y Carga) escalable utilizando PySpark para procesar un dataset masivo de viajes de taxi de la Ciudad de Nueva York (NYC Taxi Trips).
El pipeline debe asegurar:
1.	Calidad de Datos: Limpiar y filtrar outliers.
2.	Generación de Valor: Derivar nuevas características analíticas (ej., duración del viaje, tarifa por milla).
3.	Rendimiento: Aplicar optimizaciones clave de Spark (particionamiento, caching, formato columnar) para manejar millones de registros de manera eficiente.
4.	Generación de Insights: Producir métricas agregadas listas para el consumo analítico.
________________________________________
📝 Bitácora del Proyecto (README.md Estructura)
Utiliza la siguiente estructura para tu archivo README.md.
# 🚕 NYC Taxi Trips ETL Pipeline (PySpark/Spark SQL)
Este repositorio contiene la implementación de un pipeline de Ingeniería de Datos (ETL) diseñado para procesar el conjunto de datos de viajes de taxi de NYC a gran escala, utilizando Apache Spark (PySpark) para asegurar rendimiento y escalabilidad.
________________________________________
🚀 Stack Tecnológico
•	Motor de Procesamiento: Apache Spark 3.x (PySpark)
•	Lenguaje: Python 3.x
•	Almacenamiento (Entrada/Salida): AWS S3 o Google Cloud Storage (GCS)
•	Formato de Datos: Parquet (Optimización Columnar)
•	Entorno: Databricks, Amazon EMR o Cluster Spark local.
________________________________________
⚙️ Procedimiento Detallado del ETL
El script nyc_taxi_etl.py ejecuta las siguientes fases:
Fase 1: Extracción (E) y Configuración
1.	Inicialización: Crea la sesión de Spark (SparkSession).
2.	Lectura Optimización (Esquema Explícito): Define el esquema (StructType) de manera explícita para evitar la lenta inferencia de tipos por parte de Spark.
3.	Carga de Datos: Lee los archivos .csv desde la fuente en la nube (S3/GCS) en modo multiline con el esquema definido.
Fase 2: Limpieza y Filtrado de Outliers (L)
Se aplica un conjunto estricto de reglas de calidad de datos para asegurar la validez de los viajes:
•	Filtra viajes con duraciones no válidas (hora de recogida < hora de bajada).
•	Elimina registros con trip_distance o total_amount iguales o menores a cero.
•	Filtra viajes con passenger_count nulo o cero.
•	Optimización: Aplica df.cache() al DataFrame limpio para acelerar las múltiples transformaciones y agregaciones posteriores.
Fase 3: Transformación (T) y Feature Engineering
Se crean nuevas columnas de alto valor analítico:
•	trip_duration_seconds: Calcula la duración exacta del viaje.
•	fare_per_mile: Calcula el costo por milla recorrida.
•	tip_percentage: Porcentaje de propina sobre el monto total.
•	pickup_hour, pickup_day, trip_year, trip_month: Características de tiempo para el análisis de series temporales.
•	trip_category: Clasificación del viaje como "Largo" o "Corto" basado en una distancia umbral (ej., 5 millas).
Fase 4: Generación de Métricas Agregadas
Se generan Datasets analíticos clave:
•	Viajes por Hora: Conteo de viajes y promedio de tarifa total agrupado por pickup_hour.
•	Distribución Geográfica: Conteo de viajes y promedio de porcentaje de propina por PULocationID.
•	Ingresos Totales: Suma del total_amount por trip_year y trip_month.
Fase 5: Carga (L) y Optimización de Almacenamiento
1.	Formato Columnar: Escribe el DataFrame transformado en formato Parquet (.format("parquet")).
2.	Particionamiento Estratégico: Particiona la tabla final por tiempo (partitionBy("trip_year", "trip_month")) para habilitar la Poda de Particiones (Partition Pruning) y optimizar las consultas de fecha.
3.	Carga de Métricas: Almacena las tablas de métricas agregadas para el consumo rápido por aplicaciones de BI.
________________________________________
📊 Análisis de Rendimiento y Escalabilidad (Respuestas a Preguntas Técnicas)
(Esta sección debe ser respondida con los resultados y gráficos del DOCUMENTACION.pdf, pero aquí se deja el marco conceptual).
Justificación de Decisiones Técnicas
Decisión	Razón Clave	Impacto en el Rendimiento
Formato Parquet	Formato de almacenamiento columnar.	Minimiza el I/O al solo leer las columnas necesarias (Proyección de Columnas).
Particionamiento	partitionBy("year", "month").	Habilita la Poda de Particiones, reduciendo el escaneo de datos en un factor de $N$ (meses/años).
Caching (.cache())	Almacena el DataFrame limpio en la memoria/disco del cluster.	Evita la re-ejecución de las costosas fases de E/L para las agregaciones posteriores.
Esquema Explícito	Define los tipos antes de la lectura (read.csv(schema=...)).	Evita la costosa "inferencia de esquema" de Spark, que requiere una pasada completa sobre los datos.
Escalabilidad a Tiempo Real (Structured Streaming)
Para manejar el flujo constante de datos (ej., los viajes reportados cada segundo), el pipeline se escalaría a Structured Streaming con la siguiente arquitectura:
Componente	Rol en el Streaming
Fuente	Kafka (o Kinesis/PubSub) como message broker.
Procesamiento	Se reescribe el job usando spark.readStream.
Agregación	Se utiliza Ventanas de Tiempo (Windowing) y Marca de Agua (Watermarking) para calcular métricas (ej., viajes en los últimos 5 minutos) y manejar eventos tardíos.
Salida	Las métricas se escriben en una base de datos de baja latencia (ej., Cassandra o DynamoDB) para el dashboard en tiempo real.
Tolerancia a Fallos	Se utiliza un directorio de checkpointing en S3/GCS para persistir el estado del stream.
________________________________________
⏯️ Guía de Ejecución
Para reproducir este pipeline en tu entorno Spark:
1.	Requisitos: Instalar PySpark, Python 3.x. Configurar credenciales de AWS/GCP.
2.	Descarga/Clonación: git clone https://aws.amazon.com/es/what-is/repo/
3.	Ejecución:
Bash
# Reemplaza los paths de entrada y salida
spark-submit etl_job/nyc_taxi_etl.py --input_path s3a://... --output_path s3a://.
