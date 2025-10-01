# app.py — Rascal does not a dream of a Cinema
import os, sys, traceback, io, base64
from datetime import datetime
from flask import Flask, render_template, request, redirect, url_for, session, flash
from pymongo import MongoClient
from werkzeug.utils import secure_filename
from pyspark.sql import SparkSession
import matplotlib
matplotlib.use('Agg') 
import matplotlib.pyplot as plt
from pyspark.sql.functions import col, split, explode, count as spark_count, avg
import io, base64
import traceback
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
from werkzeug.security import generate_password_hash, check_password_hash
from bson.objectid import ObjectId
from datetime import datetime
import pandas as pd

# Forzar PySpark a usar el mismo Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Ruta absoluta del proyecto
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = Flask(
    __name__,
    template_folder=os.path.join(BASE_DIR, "templates"),
    static_folder=os.path.join(BASE_DIR, "static")
)
app.secret_key = "tu_clave_super_secreta"

UPLOAD_FOLDER = os.path.join(app.static_folder, "posters")
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
ALLOWED_EXT = {'png', 'jpg', 'jpeg'}

# Conexión a MongoDB
client = MongoClient("mongodb://localhost:27017")
db = client["Peliculas_database"]
users_col = db["usuarios"]
movies_col = db["peliculas"]
reviews_col = db["reseñas"]
tags_col = db["tags"]
links_col = db["links"]

# SparkSession con control de error
def get_spark_session():
    try:
        return SparkSession.builder.appName("PeliculasApp").getOrCreate()
    except Exception as e:
        print("⚠️ Error iniciando Spark:", e)
        return None

spark = get_spark_session()
if not spark:
    print("⚠️ Spark no pudo inicializarse. La app continuará sin análisis estadísticos.")
from pyspark.sql import SparkSession

def get_spark_session():
    try:
        return (
            SparkSession.builder
            .appName("PeliculasApp")
            # Configuración de memoria y cores
            .config("spark.driver.memory", "8g")        # Memoria para el driver
            .config("spark.executor.memory", "8g")      # Memoria para cada executor
            .config("spark.executor.cores", "6")        # Número de cores por executor
            .config("spark.driver.maxResultSize", "4g") # Tamaño máximo de resultados que puede recoger el driver
            .config("spark.sql.shuffle.partitions", "200")  # Particiones para operaciones de shuffle
            .getOrCreate()
        )
    except Exception as e:
        print("⚠️ Error iniciando Spark:", e)
        return None

# Helpers
def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXT

def image_to_base64_bytes(fig):
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", transparent=True)
    buf.seek(0)
    return base64.b64encode(buf.read()).decode()

# -------------------------
# INDEX Y PELÍCULAS
# -------------------------
class MovieSearch:
    def __init__(self, spark_session, mongo_collection):
        self.spark = spark_session
        self.collection = mongo_collection

    def search(self, query_text="", limit=50):
        try:
            # Traemos datos desde MongoDB
            mongo_docs = list(self.collection.find({}, {"_id": 0}))
            if not mongo_docs:
                return []

            # Crear DataFrame con esquema explícito para evitar problemas
            schema = StructType([
                StructField("movieId", StringType(), True),
                StructField("title", StringType(), True),
                StructField("year", StringType(), True),
                StructField("genres", StringType(), True),
                StructField("poster_path", StringType(), True)
            ])
            df = self.spark.createDataFrame(mongo_docs, schema=schema)

            # Filtrado por título o año
            if query_text.strip():
                query_text = query_text.strip()
                df = df.filter(
                    (col("title").rlike(f"(?i){query_text}")) |
                    (col("year").rlike(query_text))
                )

            results = df.limit(limit).toPandas().to_dict(orient="records")

            # Normalizar genres y movieId
            for r in results:
                if "genres" in r:
                    if isinstance(r["genres"], str):
                        r["genres"] = [g.strip() for g in r["genres"].split("|") if g.strip()]
                    elif not isinstance(r["genres"], list):
                        r["genres"] = []
                else:
                    r["genres"] = []

                try:
                    r["movieId"] = int(r.get("movieId", 0))
                except (ValueError, TypeError):
                    r["movieId"] = 0

            return results

        except Exception as e:
            print("⚠️ Error en búsqueda PySpark:", e)
            return []

movie_searcher = MovieSearch(spark, movies_col)


@app.route("/", methods=["GET"])
def index():
    q = request.args.get("busqueda", "").strip()
    print(f"[DEBUG] Busqueda: '{q}'")

    movies = movie_searcher.search(query_text=q, limit=50)
    print(f"[DEBUG] Películas encontradas: {len(movies)}")

    total = movies_col.count_documents({})
    coincidencias = len(movies)

    rol_usuario = None
    if "user_id" in session:
        user = users_col.find_one({"_id": ObjectId(session["user_id"])})
        if user:
            rol_usuario = user.get("rol")

    return render_template(
        "index.html",
        peliculas=movies,
        total=total,
        busqueda=q,
        coincidencias=coincidencias,
        rol_usuario=rol_usuario
    )
@app.route("/movie/<int:movieId>")
def movie_detail(movieId):
    movie = movies_col.find_one({"movieId": movieId})
    if not movie:
        flash("Película no encontrada")
        return redirect(url_for("index"))

    # Corregir genres
    if "genres" in movie:
        if isinstance(movie["genres"], str):
            movie["genres"] = [g.strip() for g in movie["genres"].split("|") if g.strip()]
        elif isinstance(movie["genres"], list):
            movie["genres"] = movie["genres"]
        else:
            movie["genres"] = []
    else:
        movie["genres"] = []

    # Obtener reseñas
    reviews_cursor = reviews_col.find({"movieId": movieId}).sort("created_at", -1).limit(50)
    reviews = []
    for r in reviews_cursor:
        reviews.append({
            "username": r.get("username", "Anónimo"),
            "rating": r.get("rating"),
            "text": r.get("text", ""),
            "created_at": r.get("created_at").strftime('%Y-%m-%d %H:%M:%S') if r.get("created_at") else "Sin fecha"
        })

    ratings = [r["rating"] for r in reviews if r.get("rating") is not None]
    avg_rating = round(sum(ratings) / len(ratings), 2) if ratings else None

    return render_template("movie_detail.html", movie=movie, ratings=ratings, avg_rating=avg_rating, reviews=reviews)

@app.route("/agregar", methods=["GET", "POST"])
def agregar():
    if "user_id" not in session:
        flash("Debes iniciar sesión para agregar películas", "error")
        return redirect(url_for("login"))

    # Verificar rol
    user = users_col.find_one({"_id": ObjectId(session["user_id"])})
    if not user or user.get("rol") != "admin":
        flash("Solo administradores pueden agregar películas", "error")
        return redirect(url_for("index"))

    if request.method == "POST":
        title = request.form["title"].strip()
        genres = [g.strip() for g in request.form["genres"].split("|") if g.strip()]
        try:
            year = int(request.form.get("year") or 0)
            movieId = int(request.form.get("movieId") or 0)
        except ValueError:
            flash("Año o MovieID inválido", "error")
            return redirect(url_for("agregar"))

        poster = request.files.get("poster")
        poster_path = None
        if poster and allowed_file(poster.filename):
            filename = secure_filename(f"{movieId}_{poster.filename}")
            poster.save(os.path.join(app.config["UPLOAD_FOLDER"], filename))
            poster_path = f"posters/{filename}"

        movies_col.insert_one({
            "movieId": movieId,
            "title": title,
            "year": year,
            "genres": genres,
            "poster_path": poster_path
        })

        flash(f"Película '{title}' agregada correctamente", "success")
        return redirect(url_for("index"))

    return render_template("agregar.html")


@app.route("/movie/<int:movieId>/rate", methods=["POST"])
def rate_movie(movieId):
    if "username" not in session:
        return redirect(url_for("login"))

    user = users_col.find_one({"username": session["username"]})
    if not user:
        flash("Usuario no encontrado")
        return redirect(url_for("login"))

    try:
        rating = float(request.form["rating"])
    except ValueError:
        flash("Calificación inválida")
        return redirect(url_for("movie_detail", movieId=movieId))

    text = request.form.get("review_text", "").strip()
    timestamp = datetime.utcnow()

    reviews_col.insert_one({
        "userId": user["_id"],
        "username": user["username"],
        "movieId": movieId,
        "rating": rating,
        "text": text,
        "created_at": timestamp
    })

    flash("Reseña enviada correctamente")
    return redirect(url_for("movie_detail", movieId=movieId))

@app.route("/user/<username>")
def user_profile(username):
    user = users_col.find_one({"username": username})
    if not user:
        flash("Usuario no encontrado")
        return redirect(url_for("index"))

    reviews = list(reviews_col.find({"userId": user["_id"]}).sort("created_at", -1).limit(100))
    return render_template("perfil.html", user=user, reviews=reviews)

# -------------------------
# ANALISIS Y ESTADÍSTICAS
# -------------------------
# --- Helpers para análisis rápidos usando agregaciones de MongoDB ---
def mongo_agg_to_pandas(mongo_cursor):
    """Convierte cursor de Mongo a lista de dicts (pandas friendly)."""
    import pandas as pd
    docs = list(mongo_cursor)
    if not docs:
        return pd.DataFrame()
    return pd.DataFrame(docs)

def ensure_genres_list_in_movies():
    """
    Normaliza la colección movies a memoria menor antes de agregar:
    - Si genres es string con pipes, no lo traemos entero a driver: hacemos pipeline en Mongo.
    """
    pass  # dejamos para no mutar DB; usamos pipeline directo en agregaciones

# --- Nuevo run_analysis --- 
@app.route("/estadisticas")
def estadisticas():
    total_movies = movies_col.count_documents({})
    total_users = users_col.count_documents({})
    total_reviews = reviews_col.count_documents({})

    # Calcular promedio de ratings
    pipeline = [
        {"$group": {"_id": None, "avg_rating": {"$avg": "$rating"}}}
    ]
    result = list(reviews_col.aggregate(pipeline))
    avg_rating = round(result[0]["avg_rating"], 2) if result else 0

    # Top 10 películas mejor valoradas
    pipeline_top = [
        {"$group": {"_id": "$movieId", "avg_rating": {"$avg": "$rating"}, "count": {"$sum": 1}}},
        {"$sort": {"avg_rating": -1, "count": -1}},
        {"$limit": 10},
        {"$lookup": {
            "from": "peliculas",  # 👈 aquí también respetamos tu nombre
            "localField": "_id",
            "foreignField": "movieId",
            "as": "movie"
        }},
        {"$unwind": "$movie"}
    ]
    top_movies = list(reviews_col.aggregate(pipeline_top))

    return render_template(
        "estadisticas.html",
        total_movies=total_movies,
        total_users=total_users,
        total_reviews=total_reviews,
        avg_rating=avg_rating,
        top_movies=top_movies,
        rating_hist=True
    )

@app.route("/estadisticas/run/<analysis_id>")
def run_analysis(analysis_id):
    try:
        query_text = request.args.get("busqueda", "").strip()

        def limpiar_dataframe(df, x_col, y_col):
            """Asegura tipos correctos para graficar."""
            if not df.empty:
                df[x_col] = df[x_col].astype(str)
                df[y_col] = pd.to_numeric(df[y_col], errors="coerce").fillna(0)
            return df

        # ===== 1) Top géneros =====
        if analysis_id == "top_genres":
            sample_doc = movies_col.find_one({}, {"genres": 1})
            pipeline = []
            if query_text:
                pipeline.append({"$match": {"title": {"$regex": query_text, "$options": "i"}}})

            if sample_doc and isinstance(sample_doc.get("genres"), str):
                pipeline.extend([
                    {"$project": {"genres": {"$split": ["$genres", "|"]}}},
                    {"$unwind": "$genres"},
                    {"$group": {"_id": "$genres", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1}},
                    {"$limit": 30},
                    {"$project": {"genre": "$_id", "count": 1, "_id": 0}}
                ])
            else:
                pipeline.extend([
                    {"$unwind": "$genres"},
                    {"$group": {"_id": "$genres", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1}},
                    {"$limit": 30},
                    {"$project": {"genre": "$_id", "count": 1, "_id": 0}}
                ])

            top_pd = mongo_agg_to_pandas(movies_col.aggregate(pipeline, allowDiskUse=True))
            top_pd = limpiar_dataframe(top_pd, "genre", "count")

            fig, ax = plt.subplots(figsize=(10, 4))
            if not top_pd.empty:
                ax.bar(top_pd["genre"], top_pd["count"])
                ax.set_xticks(range(len(top_pd["genre"])))  # ← CORREGIDO
                ax.set_xticklabels(top_pd["genre"], rotation=45, ha='right')
            ax.set_title("Top géneros")
            plt.tight_layout()
            b64 = image_to_base64_bytes(fig)
            plt.close(fig)

            total = int(top_pd["count"].sum()) if not top_pd.empty else 0
            top1 = top_pd.iloc[0]["genre"] if not top_pd.empty else "N/A"
            summary = f"Se analizaron {total} títulos (muestra top 30). Género principal: {top1}."
            return render_template("analysis_result.html", title="Top géneros",
                                   summary=summary, img_b64=b64,
                                   tabla=top_pd.to_dict(orient="records"))

        # ===== 2) Películas por año =====
        if analysis_id == "movies_per_year":
            pipeline = []
            if query_text:
                pipeline.append({"$match": {"title": {"$regex": query_text, "$options": "i"}}})
            pipeline.extend([
                {"$match": {"year": {"$exists": True, "$ne": None, "$ne": ""}}},
                {"$group": {"_id": "$year", "count": {"$sum": 1}}},
                {"$sort": {"_id": 1}},
                {"$project": {"year": "$_id", "count": 1, "_id": 0}}
            ])
            year_pd = mongo_agg_to_pandas(movies_col.aggregate(pipeline, allowDiskUse=True))
            year_pd = limpiar_dataframe(year_pd, "year", "count")

            fig, ax = plt.subplots(figsize=(10, 4))
            if not year_pd.empty:
                ax.plot(year_pd["year"], year_pd["count"], marker='o')
                ax.set_xticks(range(len(year_pd["year"])))  # ← CORREGIDO
                ax.set_xticklabels(year_pd["year"][::max(1, len(year_pd)//20)], rotation=45, ha='right')
            ax.set_title("Películas por año")
            plt.tight_layout()
            b64 = image_to_base64_bytes(fig)
            plt.close(fig)

            total = int(year_pd["count"].sum()) if not year_pd.empty else 0
            summary = f"Se encontraron {total} películas con año registrado."
            return render_template("analysis_result.html", title="Películas por año",
                                   summary=summary, img_b64=b64,
                                   tabla=year_pd.to_dict(orient="records"))

        # ===== 3) Promedio de calificaciones =====
        if analysis_id == "avg_rating":
            pipeline = [
                {"$match": {"rating": {"$exists": True, "$ne": None}}},
                {"$group": {"_id": None, "avg": {"$avg": "$rating"}, "count": {"$sum": 1}}},
                {"$project": {"avg": 1, "count": 1, "_id": 0}}
            ]
            res = list(reviews_col.aggregate(pipeline, allowDiskUse=True))
            if res:
                avg_rating = res[0]["avg"]
                count_r = res[0]["count"]
                summary = f"Promedio global: {avg_rating:.2f} sobre {count_r} reseñas."
            else:
                avg_rating = None
                summary = "No hay reseñas."
            return render_template("analysis_result.html", title="Promedio calificaciones",
                                   summary=summary, img_b64=None, tabla=[])

        # ===== 4) Top películas mejor calificadas =====
        if analysis_id == "top_rated_movies":
            min_reviews = int(request.args.get("min_reviews", 10))
            pipeline = [
                {"$match": {"rating": {"$exists": True}}},
                {"$group": {"_id": "$movieId", "avg_rating": {"$avg": "$rating"}, "count": {"$sum": 1}}},
                {"$match": {"count": {"$gte": min_reviews}}},
                {"$sort": {"avg_rating": -1}},
                {"$limit": 20},
                {"$lookup": {
                    "from": "peliculas",
                    "localField": "_id",
                    "foreignField": "movieId",
                    "as": "movie"
                }},
                {"$unwind": "$movie"},
                {"$project": {"movieId": "$_id", "avg_rating": 1, "count": 1, "title": "$movie.title", "_id": 0}}
            ]
            top_pd = mongo_agg_to_pandas(reviews_col.aggregate(pipeline, allowDiskUse=True))
            top_pd = limpiar_dataframe(top_pd, "movieId", "avg_rating")

            fig, ax = plt.subplots(figsize=(10, 4))
            if not top_pd.empty:
                ax.bar(top_pd["movieId"], top_pd["avg_rating"])
                ax.set_xticks(range(len(top_pd["movieId"])))  # ← CORREGIDO
                ax.set_xticklabels(top_pd["movieId"], rotation=45, ha='right')
            ax.set_title(f"Top películas (mín {min_reviews} reseñas)")
            plt.tight_layout()
            b64 = image_to_base64_bytes(fig)
            plt.close(fig)

            summary = f"Top {len(top_pd)} películas con al menos {min_reviews} reseñas."
            return render_template("analysis_result.html", title="Top películas mejor calificadas",
                                   summary=summary, img_b64=b64, tabla=top_pd.to_dict(orient="records"))

        # ===== 5) Reseñas por usuario =====
        if analysis_id == "reviews_per_user":
            pipeline = [
                {"$group": {"_id": "$username", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
                {"$limit": 30},
                {"$project": {"username": "$_id", "count": 1, "_id": 0}}
            ]
            user_pd = mongo_agg_to_pandas(reviews_col.aggregate(pipeline, allowDiskUse=True))
            user_pd = limpiar_dataframe(user_pd, "username", "count")

            fig, ax = plt.subplots(figsize=(10, 4))
            if not user_pd.empty:
                ax.bar(user_pd["username"], user_pd["count"])
                ax.set_xticks(range(len(user_pd["username"])))  # ← CORREGIDO
                ax.set_xticklabels(user_pd["username"], rotation=45, ha='right')
            ax.set_title("Reseñas por usuario (top 30)")
            plt.tight_layout()
            b64 = image_to_base64_bytes(fig)
            plt.close(fig)

            summary = f"Top {len(user_pd)} usuarios por número de reseñas."
            return render_template("analysis_result.html", title="Reseñas por usuario",
                                   summary=summary, img_b64=b64, tabla=user_pd.to_dict(orient="records"))

        return "Análisis no encontrado", 404

    except Exception as e:
        traceback.print_exc()
        return f"Error al ejecutar análisis: {e}", 500

# -------------------------
# AUTENTICACIÓN
# -------------------------
# helpers de autenticación
@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        username = request.form["username"].strip()
        password = request.form["password"]
        email = request.form.get("email", "").strip()

        if users_col.find_one({"username": username}):
            flash("Usuario ya existe", "error")
            return render_template("register.html")

        hashed_pw = generate_password_hash(password)

        result = users_col.insert_one({
            "username": username,
            "password": hashed_pw,
            "email": email,
            "rol": "user",
            "registered_at": datetime.utcnow(),
            "lists": []
        })

        # Guardar sesión
        session["user_id"] = str(result.inserted_id)
        session["username"] = username

        return redirect(url_for("perfil"))

    return render_template("register.html")
# ---------- PERFIL ----------
@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form["username"].strip()
        password = request.form["password"]

        user = users_col.find_one({"username": username})

        if not user:
            flash("Usuario no encontrado", "error")
            return render_template("login.html")

        # Revisar si la contraseña está hasheada
        if user["password"].startswith("pbkdf2:"):
            valid = check_password_hash(user["password"], password)
        else:
            valid = (user["password"] == password)

        if valid:
            session["user_id"] = str(user["_id"])
            session["username"] = user["username"]
            flash("Has iniciado sesión correctamente", "success")
            return redirect(url_for("perfil"))
        else:
            flash("Usuario o contraseña inválidos", "error")

    return render_template("login.html")

@app.route("/logout")
def logout():
    session.clear()  # Borra toda la sesión
    flash("Has cerrado sesión correctamente", "success")
    return redirect(url_for("index"))

@app.route("/perfil")
def perfil():
    if "user_id" not in session or "username" not in session:
        return redirect(url_for("login"))

    try:
        user_id = ObjectId(session["user_id"])

        reseñas = list(reviews_col.find(
            {"userId": user_id},
            {"_id": 0, "movieId": 1, "rating": 1, "text": 1, "created_at": 1}
        ).sort("created_at", -1).limit(50))

        watchlist = list(db["watchlist"].find(
            {"userId": user_id},
            {"_id": 0, "movieId": 1}
        ).limit(50))

        return render_template(
            "perfil.html",
            reseñas=reseñas,
            watchlist=watchlist,
            now=datetime.utcnow()
        )

    except Exception as e:
        print("⚠️ Error en perfil:", e)
        flash("Error cargando perfil", "error")
        return redirect(url_for("index"))
# ---------- WATCHLIST ----------
@app.route("/watchlist/add/<movie_id>")
def add_watchlist(movie_id):
    if "user_id" not in session:
        return redirect(url_for("login"))

    db["watchlist"].insert_one({
        "userId": ObjectId(session["user_id"]),
        "movieId": int(movie_id)
    })
    return redirect(url_for("perfil"))

@app.route("/watchlist/remove/<movie_id>")
def remove_watchlist(movie_id):
    if "user_id" not in session:
        return redirect(url_for("login"))

    db["watchlist"].delete_one({
        "userId": ObjectId(session["user_id"]),
        "movieId": int(movie_id)
    })
    return redirect(url_for("perfil"))

# -------------------------
# RUN SERVER
# -------------------------
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True, use_reloader=False)
