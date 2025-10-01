# app.py
import streamlit as st
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, explode, col
import pandas as pd
import matplotlib.pyplot as plt

# ----------------------
# Conexión a MongoDB
# ----------------------
client = MongoClient("mongodb://localhost:27017")
db = client["Peliculas_database"]
peliculas = db["peliculas"]

# ----------------------
# PySpark
# ----------------------
spark = SparkSession.builder \
    .appName("PeliculasAnalysis") \
    .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true") \
    .config("spark.python.worker.faulthandler.enabled", "true") \
    .getOrCreate()

# ----------------------
# Sidebar navegación
# ----------------------
st.sidebar.title("Películas App")
menu = st.sidebar.radio("Ir a:", ["Inicio", "Agregar película", "Estadísticas"])

# ----------------------
# Página principal: lista de películas
# ----------------------
if menu == "Inicio":
    st.title("Listado de películas")
    busqueda = st.text_input("Buscar título")
    
    if busqueda:
        lista = list(peliculas.find({"title": {"$regex": busqueda, "$options": "i"}}).limit(50))
    else:
        lista = list(peliculas.find().limit(50))
    
    st.write(f"Total de películas: {peliculas.count_documents({})}")
    
    for p in lista:
        st.write(f"**{p.get('title', '')}** ({p.get('year','')}) - {p.get('genres','')} - Dir: {p.get('director','')}")

# ----------------------
# Agregar película
# ----------------------
elif menu == "Agregar película":
    st.title("Agregar nueva película")
    title = st.text_input("Título")
    year = st.text_input("Año")
    genres = st.text_input("Géneros (separados por |)")
    director = st.text_input("Director")
    
    if st.button("Agregar"):
        if not title or not genres:
            st.error("Título y géneros son obligatorios")
        else:
            try:
                year_val = int(year) if year else None
            except ValueError:
                st.error("Año inválido")
            else:
                peliculas.insert_one({
                    "title": title,
                    "year": year_val,
                    "genres": genres,
                    "director": director
                })
                st.success("Película agregada!")

# ----------------------
# Estadísticas
# ----------------------
elif menu == "Estadísticas":
    st.title("Estadísticas de géneros")
    
    datos = list(peliculas.find({}, {"_id": 0, "genres": 1}))
    if not datos:
        st.warning("No hay datos para mostrar")
    else:
        try:
            df = spark.createDataFrame(datos).fillna({"genres": ""})
            df_generos = df.withColumn("genero", explode(split(col("genres"), "\\|")))
            conteo_generos = df_generos.groupBy("genero").count().orderBy(col("count").desc())
            top_pd = conteo_generos.limit(50).toPandas()
            top_pd = top_pd.rename(columns={"count": "cantidad"})
        except Exception:
            # Fallback Mongo
            pipeline = [
                {"$match": {"genres": {"$exists": True, "$ne": ""}}},
                {"$project": {"genres": {"$split": ["$genres", "|"]}}},
                {"$unwind": "$genres"},
                {"$group": {"_id": "$genres", "cantidad": {"$sum": 1}}},
                {"$sort": {"cantidad": -1}},
                {"$limit": 50}
            ]
            rows = list(peliculas.aggregate(pipeline))
            top_pd = pd.DataFrame([{"genero": r["_id"], "cantidad": r["cantidad"]} for r in rows])
        
        st.bar_chart(top_pd.set_index("genero")["cantidad"])
        st.dataframe(top_pd)
