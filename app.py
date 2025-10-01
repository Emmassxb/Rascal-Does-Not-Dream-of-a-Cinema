import os, sys, traceback, io, base64
from datetime import datetime
from flask import Flask, render_template, request, redirect, url_for, session, flash, jsonify
from pymongo import MongoClient
from werkzeug.utils import secure_filename
from pyspark.sql import SparkSession
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
from bson.objectid import ObjectId
from werkzeug.security import generate_password_hash, check_password_hash
from functools import wraps

# ───────── CONFIG ─────────
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, template_folder=os.path.join(BASE_DIR, "templates"), static_folder=os.path.join(BASE_DIR, "static"))
app.secret_key = os.environ.get('FLASK_SECRET', 'cambia_esto_en_produccion')

UPLOAD_FOLDER = os.path.join(app.static_folder, "posters")
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
ALLOWED_EXT = {'png', 'jpg', 'jpeg'}

# Mongo
client = MongoClient("mongodb://localhost:27017")
db = client["Peliculas_database"]
users_col = db["usuarios"]
movies_col = db["peliculas"]
reviews_col = db["reseñas"]
follow_col = db["followers"]
watchlist_col = db["watchlist"]

# Spark: no iniciar por defecto (evita bloquear la app).
spark_session = None
def get_spark_session_singleton():
    global spark_session
    if spark_session is None:
        # Si quieres usar Spark, descomenta la siguiente parte
        print("[INFO] Spark no instanciado por defecto (evita bloqueo). Usa get_spark_session_singleton() si lo necesitas.")
        # from pyspark.sql import SparkSession
        # spark_session = SparkSession.builder \
        #     .appName("PeliculasApp") \
        #     .config("spark.driver.memory", "4g") \
        #     .config("spark.executor.memory", "4g") \
        #     .config("spark.sql.shuffle.partitions", "50") \
        #     .config("spark.mongodb.input.uri", "mongodb://127.0.0.1/Peliculas_database.peliculas") \
        #     .config("spark.mongodb.output.uri", "mongodb://127.0.0.1/Peliculas_database.peliculas") \
        #     .getOrCreate()
    return spark_session

# Helpers
def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXT

def image_to_base64_bytes(fig):
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", transparent=True)
    buf.seek(0)
    data = base64.b64encode(buf.read()).decode()
    plt.close(fig)
    return data

# -------------------------
# Autenticación y decoradores
# -------------------------
@app.route('/register', methods=['GET', 'POST'])
def register():
    if request.method == 'POST':
        username = request.form['username'].strip()
        password = request.form['password']
        email = request.form.get('email','').strip()
        if users_col.find_one({'username': username}):
            flash('Usuario ya existe', 'error')
            return render_template('register.html')
        hashed = generate_password_hash(password)
        r = users_col.insert_one({'username': username, 'password': hashed, 'email': email, 'rol':'user', 'registered_at': datetime.utcnow()})
        session['user_id'] = str(r.inserted_id)
        session['username'] = username
        flash('Registro exitoso', 'success')
        return redirect(url_for('perfil'))
    return render_template('register.html')

@app.route('/login', methods=['GET','POST'])
def login():
    if request.method=='POST':
        username = request.form['username'].strip()
        password = request.form['password']
        user = users_col.find_one({'username': username})
        if not user:
            flash('Usuario no encontrado', 'error')
            return render_template('login.html')
        if not user.get('password'):
            flash('Cuenta con contraseña no válida', 'error')
            return render_template('login.html')
        valid = check_password_hash(user['password'], password)
        if valid:
            session['user_id'] = str(user['_id'])
            session['username'] = user['username']
            session['rol'] = user.get('rol','user')
            flash('Has iniciado sesión', 'success')
            return redirect(url_for('index'))
        else:
            flash('Credenciales inválidas', 'error')
    return render_template('login.html')

@app.route('/logout')
def logout():
    session.clear()
    flash('Sesión cerrada', 'success')
    return redirect(url_for('index'))

def require_login(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if 'user_id' not in session:
            flash('Debes iniciar sesión', 'error')
            return redirect(url_for('login'))
        return f(*args, **kwargs)
    return wrapper

def require_admin(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if session.get('rol') != 'admin':
            flash('Acceso denegado (solo admin)', 'error')
            return redirect(url_for('index'))
        return f(*args, **kwargs)
    return wrapper

# -------------------------
# CRUD Películas (admin)
# -------------------------
@app.route('/admin/movie/add', methods=['GET','POST'])
@require_login
@require_admin
def admin_add_movie():
    if request.method=='POST':
        try:
            title = request.form['title'].strip()
            movieId = int(request.form.get('movieId') or 0)
            year = request.form.get('year') or None
            genres = request.form.get('genres','')
            genres = [g.strip() for g in genres.split('|') if g.strip()]
            director = request.form.get('director','').strip()
            cast = [c.strip() for c in request.form.get('cast','').split('|') if c.strip()]

            poster = request.files.get('poster')
            poster_path = None
            if poster and allowed_file(poster.filename):
                filename = secure_filename(f"{movieId}_{poster.filename}")
                poster.save(os.path.join(app.config['UPLOAD_FOLDER'], filename))
                poster_path = f'posters/{filename}'

            movies_col.update_one({'movieId': movieId}, {'$set':{
                'movieId': movieId, 'title': title, 'year': year, 'genres': genres,
                'director': director, 'cast': cast, 'poster_path': poster_path
            }}, upsert=True)
            flash('Película agregada/actualizada', 'success')
            return redirect(url_for('index'))
        except Exception as e:
            traceback.print_exc()
            flash('Error al agregar película', 'error')
    return render_template('admin_add_movie.html')

@app.route('/admin/movie/edit/<int:movieId>', methods=['GET','POST'])
@require_login
@require_admin
def admin_edit_movie(movieId):
    movie = movies_col.find_one({'movieId': movieId})
    if request.method=='POST':
        data = {}
        for k in ['title','year','director']:
            if request.form.get(k):
                data[k] = request.form.get(k)
        if request.form.get('genres'):
            data['genres'] = [g.strip() for g in request.form.get('genres').split('|') if g.strip()]
        if request.form.get('cast'):
            data['cast'] = [c.strip() for c in request.form.get('cast').split('|') if c.strip()]
        movies_col.update_one({'movieId': movieId}, {'$set': data})
        flash('Película actualizada', 'success')
        return redirect(url_for('movie_detail', movieId=movieId))
    return render_template('admin_edit_movie.html', movie=movie)

# -------------------------
# Buscador / Index
# -------------------------
class MovieSearch:
    def __init__(self, mongo_collection, batch_size=1000):
        self.collection = mongo_collection
        self.batch_size = batch_size

    def _mongo_cursor_batches(self, filter_q, projection=None):
        cursor = self.collection.find(filter_q, projection or {})
        cursor.batch_size(self.batch_size)
        for doc in cursor:
            yield doc

    def search(self, qtext='', tipo='movies', limit=100):
        q = qtext.strip()
        results = []

        if tipo == 'users':
            cursor = users_col.find({'username': {'$regex': q, '$options': 'i'}}).limit(limit)
            for u in cursor:
                results.append({'username': u['username'], 'id': str(u['_id'])})
            return results

        if tipo == 'movies':
            projection = {'_id':0}
            idx = 0
            for doc in self._mongo_cursor_batches({'title': {'$regex': q, '$options': 'i'}} if q else {}, projection):
                results.append(doc)
                idx += 1
                if idx >= limit:
                    break
            return results

        if tipo == 'directors':
            cursor = movies_col.find({'director': {'$regex': q, '$options': 'i'}}, {'director':1, '_id':0}).limit(limit)
            directors_set = set()
            for doc in cursor:
                if doc.get('director'):
                    directors_set.add(doc['director'])
            return [{'director': d} for d in directors_set]

        if tipo == 'cast':
            cursor = movies_col.find({'cast': {'$regex': q, '$options': 'i'}}, {'cast':1, '_id':0}).limit(limit)
            cast_set = set()
            for doc in cursor:
                if doc.get('cast'):
                    cast_set.update([c for c in doc['cast'] if q.lower() in c.lower()])
            return [{'cast': c} for c in cast_set]

        if tipo == 'genres':
            cursor = movies_col.find({'genres': {'$regex': q, '$options': 'i'}}, {'genres':1, '_id':0}).limit(limit)
            genres_set = set()
            for doc in cursor:
                if doc.get('genres'):
                    # support list or string
                    if isinstance(doc['genres'], list):
                        candidates = [g for g in doc['genres'] if q.lower() in g.lower()]
                    else:
                        candidates = [g for g in str(doc['genres']).split('|') if q.lower() in g.lower()]
                    genres_set.update(candidates)
            return [{'genre': g} for g in genres_set]

        return []

movie_searcher = MovieSearch(movies_col, batch_size=500)

@app.route('/', methods=['GET'])
def index():
    q = request.args.get('busqueda', '').strip()

    if q:
        peliculas = movie_searcher.search(q, tipo='movies', limit=50)
        directores = movie_searcher.search(q, tipo='directors', limit=50)
        cast = movie_searcher.search(q, tipo='cast', limit=50)
        generos = movie_searcher.search(q, tipo='genres', limit=50)
        usuarios = movie_searcher.search(q, tipo='users', limit=50)
    else:
        pipeline = [
            {'$lookup': {
                'from': 'reseñas',
                'localField': 'movieId',
                'foreignField': 'movieId',
                'as': 'reviews'
            }},
            {'$addFields': {'rating_avg': {'$avg': '$reviews.rating'}}},
            {'$sort': {'rating_avg': -1}},
            {'$limit': 10}
        ]
        peliculas = list(movies_col.aggregate(pipeline))

        directores, cast, generos, usuarios = [], [], [], []

    return render_template('index.html', busqueda=q, peliculas=peliculas,
                           directores=directores, cast=cast, generos=generos, usuarios=usuarios)

@app.route('/movie/<int:movieId>')
def movie_detail(movieId):
    movie = movies_col.find_one({'movieId': movieId})
    if not movie:
        flash('Película no encontrada','error')
        return redirect(url_for('index'))

    if isinstance(movie.get('genres'), str):
        movie['genres'] = [g.strip() for g in movie['genres'].split('|') if g.strip()]

    movie_reviews = list(reviews_col.find({'movieId': movieId}).sort('created_at', -1).limit(200))
    ratings = [r['rating'] for r in movie_reviews if r.get('rating') is not None]
    avg_rating = round(sum(ratings)/len(ratings), 2) if ratings else None

    b64_graph = None
    if ratings:
        # estilo oscuro para gráficos
        sns.set_theme(style="darkgrid")
        plt.rcParams.update({
            "axes.facecolor": "#2E2E2E",
            "figure.facecolor": "#2E2E2E",
            "axes.edgecolor": "white",
            "axes.labelcolor": "white",
            "xtick.color": "white",
            "ytick.color": "white",
            "text.color": "white",
            "grid.color": "#555555",
            "grid.linestyle": "--",
        })
        sns.set_palette("bright")

        fig = plt.figure(figsize=(6,4))
        ax = fig.add_subplot(1,1,1)
        sns.histplot(ratings, bins=5, kde=False, ax=ax)
        ax.set_title("Distribución de Calificaciones")
        ax.set_xlabel("Calificación")
        ax.set_ylabel("Cantidad")
        b64_graph = image_to_base64_bytes(fig)

    return render_template('movie_detail.html', movie=movie, reviews=movie_reviews, avg_rating=avg_rating, ratings_graph=b64_graph)

# -------------------------
# Reviews / watchlist / follow
# -------------------------
@app.route('/movie/<int:movieId>/rate', methods=['POST'])
@require_login
def rate_movie(movieId):
    user = users_col.find_one({'_id': ObjectId(session['user_id'])})
    try:
        rating = float(request.form.get('rating'))
    except Exception:
        flash('Calificación inválida','error')
        return redirect(url_for('movie_detail', movieId=movieId))
    text = request.form.get('review_text','').strip()
    reviews_col.insert_one({'userId': user['_id'], 'username': user['username'], 'movieId': movieId, 'rating': rating, 'text': text, 'created_at': datetime.utcnow()})
    flash('Reseña guardada','success')
    return redirect(url_for('movie_detail', movieId=movieId))

@app.route('/watchlist/add/<int:movieId>')
@require_login
def add_watchlist(movieId):
    watchlist_col.update_one({'userId': ObjectId(session['user_id']), 'movieId': movieId}, {'$set':{'userId': ObjectId(session['user_id']), 'movieId': movieId}}, upsert=True)
    flash('Añadido a watchlist','success')
    return redirect(url_for('perfil'))

@app.route('/watchlist/remove/<int:movieId>')
@require_login
def remove_watchlist(movieId):
    watchlist_col.delete_one({'userId': ObjectId(session['user_id']), 'movieId': movieId})
    flash('Eliminado de watchlist','success')
    return redirect(url_for('perfil'))

@app.route('/user/<username>')
def user_profile(username):
    user = users_col.find_one({'username': username})
    if not user:
        flash('Usuario no encontrado','error')
        return redirect(url_for('index'))
    reviews = list(reviews_col.find({'userId': user['_id']}).sort('created_at', -1).limit(200))
    is_following = False
    if 'user_id' in session:
        is_following = follow_col.find_one({'follower': ObjectId(session['user_id']), 'followed': user['_id']}) is not None
    return render_template('perfil_publico.html', user=user, reviews=reviews, is_following=is_following)

@app.route('/follow/<username>')
@require_login
def follow_user(username):
    target = users_col.find_one({'username': username})
    if not target:
        flash('Usuario no existe','error')
        return redirect(url_for('index'))
    follow_col.update_one({'follower': ObjectId(session['user_id']), 'followed': target['_id']}, {'$set': {'follower': ObjectId(session['user_id']), 'followed': target['_id']}}, upsert=True)
    flash('Ahora sigues a '+username,'success')
    return redirect(url_for('user_profile', username=username))

@app.route('/unfollow/<username>')
@require_login
def unfollow_user(username):
    target = users_col.find_one({'username': username})
    if target:
        follow_col.delete_one({'follower': ObjectId(session['user_id']), 'followed': target['_id']})
    flash('Dejaste de seguir a '+username,'success')
    return redirect(url_for('user_profile', username=username))

@app.route('/perfil')
@require_login
def perfil():
    user = users_col.find_one({'_id': ObjectId(session['user_id'])})
    reseñas = list(reviews_col.find({'userId': user['_id']}).sort('created_at',-1).limit(100))
    watchlist = list(watchlist_col.find({'userId': user['_id']}).limit(100))
    following = list(follow_col.find({'follower': user['_id']}))
    followers = list(follow_col.find({'followed': user['_id']}))
    return render_template('perfil.html', user=user, reseñas=reseñas, watchlist=watchlist, following=following, followers=followers)

# -------------------------
# ADMIN: list de análisis y ejecución
# -------------------------
@app.route('/admin/analisis')
@require_login
@require_admin
def analisis_index():
    analyses = [
        {'id':'top_genres','title':'Top géneros'},
        {'id':'movies_per_year','title':'Películas por año'},
        {'id':'top_directors','title':'Top directores'},
        {'id':'top_actors','title':'Top actores'},
        {'id':'ratings_distribution','title':'Distribución de calificaciones'},
    ]
    return render_template('admin_analisis.html', analyses=analyses)

@app.route('/admin/analisis/run/<analysis_id>')
@require_login
@require_admin
def run_admin_analysis(analysis_id):
    # NOTA: No forzamos spark; usamos agregaciones Mongo para speed
    q = request.args.get('busqueda','').strip()
    sns.set_theme(style="darkgrid")
    plt.rcParams.update({
        "axes.facecolor": "#2E2E2E",
        "figure.facecolor": "#2E2E2E",
        "axes.edgecolor": "white",
        "axes.labelcolor": "white",
        "xtick.color": "white",
        "ytick.color": "white",
        "text.color": "white",
        "grid.color": "#555555",
        "grid.linestyle": "--",
    })
    sns.set_palette("bright")

    def df_from_pipeline(pipeline):
        rows = list(movies_col.aggregate([p for p in pipeline], allowDiskUse=True))
        if not rows:
            return pd.DataFrame()
        return pd.DataFrame(rows)

    # TOP GÉNEROS
    if analysis_id == 'top_genres':
        sample = movies_col.find_one({}, {'genres':1})
        pipeline = []
        if q:
            pipeline.append({'$match': {'genres': {'$regex': q, '$options':'i'}}})
        if sample and isinstance(sample.get('genres'), str):
            pipeline += [
                {'$project': {'genres': {'$split':['$genres','|']}}}, {'$unwind':'$genres'},
                {'$group': {'_id':'$genres','count':{'$sum':1}}},
                {'$sort': {'count': -1}}, {'$limit': 50},
                {'$project': {'genre':'$_id','count':1,'_id':0}}
            ]
        else:
            pipeline += [
                {'$unwind':'$genres'},
                {'$group': {'_id':'$genres','count':{'$sum':1}}},
                {'$sort': {'count': -1}}, {'$limit': 50},
                {'$project': {'genre':'$_id','count':1,'_id':0}}
            ]
        df = df_from_pipeline(pipeline)
        if not df.empty:
            fig, ax = plt.subplots(figsize=(10,5))
            sns.barplot(x='genre', y='count', data=df, ax=ax)
            ax.set_title("Top Géneros")
            plt.xticks(rotation=45, ha='right')
            return render_template('analysis_result.html', title='Top géneros', summary=f"Top {len(df)} géneros", img_b64=image_to_base64_bytes(fig), tabla=df.to_dict(orient='records'))

    # PELÍCULAS POR AÑO
    if analysis_id == 'movies_per_year':
        pipeline = []
        if q:
            pipeline.append({'$match': {'title': {'$regex': q, '$options': 'i'}}})
        pipeline += [
            {'$group': {'_id': '$year', 'count': {'$sum': 1}}},
            {'$sort': {'_id': 1}}
        ]
        df = df_from_pipeline(pipeline)
        if not df.empty:
            fig, ax = plt.subplots(figsize=(10,5))
            sns.lineplot(data=df, x='_id', y='count', marker='o', ax=ax)
            ax.set_title("Películas por Año")
            return render_template('analysis_result.html', title='Películas por Año', summary="Conteo anual", img_b64=image_to_base64_bytes(fig), tabla=df.to_dict(orient='records'))

    # TOP DIRECTORES
    if analysis_id == 'top_directors':
        pipeline = []
        if q:
            pipeline.append({'$match': {'director': {'$regex': q, '$options': 'i'}}})
        pipeline += [
            {'$group': {'_id': '$director', 'count': {'$sum': 1}}},
            {'$sort': {'count': -1}}, {'$limit': 20}
        ]
        df = df_from_pipeline(pipeline)
        if not df.empty:
            fig, ax = plt.subplots(figsize=(10,5))
            sns.barplot(x='_id', y='count', data=df, ax=ax)
            ax.set_title("Top Directores")
            plt.xticks(rotation=45, ha='right')
            return render_template('analysis_result.html', title='Top Directores', summary="Directores con más películas", img_b64=image_to_base64_bytes(fig), tabla=df.to_dict(orient='records'))

    # TOP ACTORES
    if analysis_id == 'top_actors':
        pipeline = []
        if q:
            pipeline.append({'$match': {'cast': {'$regex': q, '$options': 'i'}}})
        pipeline += [
            {'$unwind': '$cast'},
            {'$group': {'_id': '$cast', 'count': {'$sum': 1}}},
            {'$sort': {'count': -1}}, {'$limit': 20}
        ]
        df = df_from_pipeline(pipeline)
        if not df.empty:
            fig, ax = plt.subplots(figsize=(10,5))
            sns.barplot(x='_id', y='count', data=df, ax=ax)
            ax.set_title("Top Actores")
            plt.xticks(rotation=45, ha='right')
            return render_template('analysis_result.html', title='Top Actores', summary="Actores con más películas", img_b64=image_to_base64_bytes(fig), tabla=df.to_dict(orient='records'))

    # DISTRIBUCIÓN CALIFICACIONES
    if analysis_id == 'ratings_distribution':
        # usar collection reseñas
        pipeline = []
        if q:
            pipeline.append({'$match': {'text': {'$regex': q, '$options': 'i'}}})
        pipeline += [
            {'$group': {'_id': '$rating', 'count': {'$sum': 1}}},
            {'$sort': {'_id': 1}}
        ]
        rows = list(reviews_col.aggregate(pipeline, allowDiskUse=True))
        df = pd.DataFrame(rows) if rows else pd.DataFrame()
        if not df.empty:
            fig, ax = plt.subplots(figsize=(8,5))
            sns.barplot(x='_id', y='count', data=df, ax=ax)
            ax.set_title("Distribución de Calificaciones")
            ax.set_xlabel("Calificación")
            ax.set_ylabel("Cantidad")
            return render_template('analysis_result.html', title='Distribución de Calificaciones', summary="Histograma de calificaciones", img_b64=image_to_base64_bytes(fig), tabla=df.to_dict(orient='records'))

    return render_template('analysis_result.html', title='Análisis', summary='Sin datos', img_b64=None, tabla=[])

# -------------------------
# API búsqueda
# -------------------------
@app.route('/api/search')
def api_search():
    q = request.args.get('q','').strip()
    tipo = request.args.get('tipo','movies')
    results = movie_searcher.search(q, tipo=tipo, limit=100)
    return jsonify(results)

# Run
if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000)
