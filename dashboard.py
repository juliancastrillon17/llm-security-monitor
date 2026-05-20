import streamlit as tf
import pandas as pd
import psycopg2
import plotly.express as px
import time

tf.set_page_config(page_title="LLM Security Monitor", layout="wide")
tf.title("🛡️ Dashboard de Monitoreo de Seguridad en LLMs (WildChat)")

def load_data():
    conn = psycopg2.connect(
        host="localhost",
        port=5433, 
        database="llm_monitoring",
        user="admin",
        password="admin"
    )
    query = "SELECT timestamp, language, estimated_tokens, security_status FROM security_logs;"
    df = pd.read_sql(query, conn)
    conn.close()
    return df

placeholder = tf.empty()

while True:
    try:
        df = load_data()
        
        with placeholder.container():
            total_prompts = len(df)
            incidents = len(df[df['security_status'] != 'Safe'])
            
            col1, col2, col3 = tf.columns(3)
            col1.metric("Total Prompts Analizados", f"{total_prompts:,}")
            col2.metric("Alertas de Seguridad Detectadas", f"{incidents:,}", delta=f"{incidents} críticos", delta_color="inverse")
            col3.metric("Idioma Principal", df['language'].mode()[0].upper() if not df.empty else "N/A")
            
            tf.write("---")
            
            col_left, col_right = tf.columns(2)
            
            with col_left:
                tf.subheader("🚨 Distribución del Estado de Seguridad")
                fig_pie = px.pie(df, names='security_status', color='security_status',
                                 color_discrete_map={'Safe': '#2ecc71', 'Jailbreak_Attempt': '#e74c3c', 'PII_Leak_Risk': '#f1c40f'},
                                 hole=0.4)
                tf.plotly_chart(fig_pie, use_container_width=True)
                
            with col_right:
                tf.subheader("🌐 Idiomas más Comunes en los Prompts")
                lang_counts = df['language'].value_counts().reset_index()
                fig_bar = px.bar(lang_counts, x='language', y='count', 
                                 labels={'language': 'Idioma', 'count': 'Cantidad'},
                                 color='count', color_continuous_scale='Blues')
                tf.plotly_chart(fig_bar, use_container_width=True)
                
            tf.subheader("📋 Últimos registros analizados por Spark (Top 5)")
            tf.dataframe(df.tail(5).sort_index(ascending=False), use_container_width=True)
            
    except Exception as e:
        tf.error(f"Esperando datos o error de conexión: {e}")
        
    time.sleep(3)