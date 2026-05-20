import json
from datasets import load_dataset

print("⏳ Conectando con Hugging Face para descargar una muestra de WildChat...")

dataset = load_dataset("allenai/WildChat", split="train", streaming=True)
muestra = list(dataset.take(5000))

print(f"📂 Conversión iniciada. Guardando {len(muestra)} registros en formato JSON...")

with open("wildchat_data.json", "w", encoding="utf-8") as f:
    for item in muestra:
        conversation = item.get("conversation", [])
        
        user_prompt = "Prompt vacío"
        lang = "en"
        
        if conversation:
            user_prompt = conversation[0].get("content", "Prompt vacío")
            lang = item.get("language", "en")

        clean_record = {
            "prompt": user_prompt,
            "language": lang
        }
        f.write(json.dumps(clean_record, ensure_ascii=False) + "\n")

print("✅ ¡Listo! El archivo 'wildchat_data.json' se ha creado en tu carpeta.")