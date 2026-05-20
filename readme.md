***

# 🛡️ Sistema de Monitoreo de Seguridad en Tiempo Real para LLMs

Este proyecto implementa una arquitectura de Big Data de extremo a extremo (End-to-End) diseñada para capturar, procesar, analizar y visualizar interacciones de usuarios con Modelos de Lenguaje Grande (LLMs) en tiempo real. 

Utilizando una muestra analítica del dataset real **WildChat** (de Allen Institute for AI), el sistema intercepta los prompts enviados por los usuarios y los somete a un pipeline de evaluación continua para detectar amenazas críticas de ciberseguridad (intentos de *Jailbreak*) y riesgos de privacidad (fuga de Información de Identificación Personal - *PII*), persistiendo las métricas en una base de datos relacional para su posterior visualización en un tablero interactivo.

---

## 🏗️ Arquitectura de la Solución

El flujo de datos se compone de cuatro capas principales que operan de forma desacoplada y asíncrona:

1. **Capa de Ingesta (Productor de Kafka):** Un script en Python simula el tráfico continuo leyendo de manera secuencial los prompts del dataset **WildChat**, emitiendo eventos estructurados en formato JSON hacia un clúster de mensajería distribuida.
2. **Capa de Mensajería (Apache Kafka & Zookeeper):** Actúa como el buffer de alta disponibilidad y tolerancia a fallos, reteniendo los mensajes en el tópico `llm-user-interactions`.
3. **Capa de Procesamiento en Tiempo Real (Apache Spark Structured Streaming):** El motor principal consume los micro-batches desde Kafka, deserializa el JSON, aplica transformaciones avanzadas mediante Funciones Definidas por el Usuario (UDF) con expresiones regulares para la clasificación de seguridad, y formatea temporalmente los registros.
4. **Capa de Almacenamiento y Análisis (PostgreSQL & Streamlit):** Spark persiste los datos enriquecidos mediante un conector JDBC en una base de datos PostgreSQL alojada en Docker. Finalmente, una aplicación web analítica construida con Streamlit consulta los registros históricos en bucle cerrado para renderizar indicadores clave de rendimiento (KPIs) y gráficos interactivos.

---

## 🛠️ Tecnologías y Requisitos Utilizados

Asegúrate de tener instaladas las siguientes herramientas globales en tu sistema operativo (Windows/Linux/Mac):

* **Python 3.11 o superior** (Se recomienda Python 3.12 o 3.13)
* **Docker Desktop** (Con soporte para Docker Compose)
* **Java OpenJDK 11 o 17** (Requisito indispensable para que Spark funcione localmente)
* **DBeaver Community Edition** (O cualquier cliente SQL para la validación visual)

---

## 📂 Estructura del Proyecto

El directorio de trabajo debe estar organizado de la siguiente manera:

```text
monitoreo-seguridad-llms/
├── docker-compose.yml          # Orquestación de contenedores (Kafka, Zookeeper, Spark, Postgres)
├── requirements.txt            # Dependencias de Python de todo el ecosistema
├── download_wildchat.py        # Script extractor de datos desde Hugging Face
├── producer.py                 # Productor de eventos de Kafka (Simulador en tiempo real)
├── dashboard.py                # Aplicación web analítica interactiva (Streamlit + Plotly)
└── spark_apps/
    └── spark_processor.py      # Script principal de Spark Structured Streaming
```
---

## 🚀 Guía de Despliegue Paso a Paso

Sigue rigurosamente este orden para inicializar todo el ecosistema sin conflictos de red o de sincronización:

### Paso 1: Configurar el Entorno de Python e Instalar Dependencias
Abre una terminal de **PowerShell** o tu consola del sistema en la raíz del proyecto y ejecuta el comando para instalar todas las librerías necesarias especificadas en el manifiesto:

```powershell
├── pip install -r requirements.txt
├── python .\download_wildchat.py # Descargar el dataset en caso de que no esté incluído
├── python producer.py
├── docker exec -it spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.5.4 /opt/spark/apps/spark_processor.py
└── streamlit run dashboard.py
```
***