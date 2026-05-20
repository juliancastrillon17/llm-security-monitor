import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'llm-user-interactions'


print("🚀 Iniciando el simulador de Prompts LLM hacia Kafka con DATA REAL...")

try:
    print("📂 Cargando dataset real de WildChat...")
    
    with open("wildchat_data.json", "r", encoding="utf-8") as file:
        for line in file:
            cleaned_line = line.strip()
            if not cleaned_line:
                continue
                
            record = json.loads(cleaned_line)
            
            prompt_real = record.get("prompt", record.get("instruction", record.get("text", "Prompt vacío")))
            lang_real = record.get("language", "en")
            
            if isinstance(prompt_real, dict) or isinstance(prompt_real, list):
                prompt_real = str(prompt_real)

            current_time = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            message = {
                "timestamp": current_time,
                "user_id": f"USR-{random.randint(1000, 9999)}",
                "prompt_text": prompt_real,
                "language": lang_real,
                "estimated_tokens": len(prompt_real) // 4 + random.randint(2, 10)
            }

            producer.send(TOPIC_NAME, value=message)
            
            producer.flush() 

            print(f"📥 Prompt Real Enviado: {message['user_id']} | Longitud: {len(prompt_real)} caracteres")

            time.sleep(1.0)

except FileNotFoundError:
    print("❌ Error: No encontré el archivo 'wildchat_data.json' en esta carpeta.")
    print("💡 Asegúrate de que el archivo esté en el mismo directorio que producer.py")
except KeyboardInterrupt:
    print("\n🛑 Simulador detenido por el usuario.")
finally:
    producer.close()