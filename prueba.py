from faker import Faker
from pymongo import MongoClient
from random import randint, uniform
import time

fake = Faker()

# Conexión a MongoDB
client = MongoClient("mongodb://localhost:27017")
db = client["Peliculas_database"]
users_col = db["usuarios"]
reviews_col = db["reseñas"]

# Configuración
TOTAL_USUARIOS = 5000       # Número de usuarios falsos
TOTAL_PELICULAS = 86000     # Número de películas en tu dataset
TOTAL_RESEÑAS = 5_000_000   # Total de reseñas a generar

print(f"⚙️ Creando {TOTAL_USUARIOS} usuarios falsos...")
users_col.delete_many({})  # Limpia usuarios anteriores
usuarios = []

for i in range(1, TOTAL_USUARIOS + 1):
    usuario = {
        "_id": i,
        "username": fake.user_name(),
        "email": fake.email(),
        "password": fake.password(length=10),
        "rol": "user",
        "registered_at": fake.date_time_this_decade()
    }
    usuarios.append(usuario)

users_col.insert_many(usuarios)
print("✅ Usuarios creados.")

print(f"⚙️ Generando {TOTAL_RESEÑAS} reseñas...")
reviews_col.delete_many({})  # Limpia reseñas anteriores

batch_size = 10000
batches = TOTAL_RESEÑAS // batch_size

start_time = time.time()

for batch in range(batches):
    docs = []
    for _ in range(batch_size):
        doc = {
            "userId": randint(1, TOTAL_USUARIOS),
            "movieId": randint(1, TOTAL_PELICULAS),
            "rating": round(uniform(1.0, 10.0), 1),  # Calificación entre 1 y 10
            "text": fake.sentence(nb_words=15),
            "timestamp": int(time.time()) - randint(0, 31536000)  # Último año
        }
        docs.append(doc)

    reviews_col.insert_many(docs)
    if (batch + 1) % 10 == 0:
        print(f"📌 Insertadas {(batch+1) * batch_size} reseñas...")

end_time = time.time()
print(f"🏁 Completado en {round(end_time - start_time, 2)} segundos")
