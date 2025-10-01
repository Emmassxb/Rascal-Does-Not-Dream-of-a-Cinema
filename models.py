from pymongo import MongoClient
from datetime import datetime

class MongoConn:
    def __init__(self, uri="mongodb://localhost:27017", dbname="peliculas_db"):
        self.client = MongoClient(uri)
        self.db = self.client[dbname]

class UserService:
    def __init__(self, db):
        self.users = db.users

    def create_user(self, username, password_hash, email, rol="user"):
        doc = {"username": username, "password_hash": password_hash, "email": email,
               "rol": rol, "registered_at": datetime.utcnow(), "lists": []}
        return self.users.insert_one(doc)

    def authenticate(self, username, password_hash):
        return self.users.find_one({"username": username, "password_hash": password_hash})

    # más métodos: add_list, add_review, get_profile, ...

class MovieService:
    def __init__(self, db):
        self.movies = db.movies

    def add_movie(self, movie_doc):
        return self.movies.insert_one(movie_doc)

    def find_by_title(self, q, limit=50):
        return list(self.movies.find({"title": {"$regex": q, "$options": "i"}}).limit(limit))

    # etc.

class AnalysisService:
    def __init__(self, spark, db):
        self.spark = spark
        self.db = db

    def top_genres(self, limit=20):
        # implementado en app.py o aquí
        pass

    # otros análisis...
