---
layout: default
title: Inicio
---

# Bienvenido a mi Blog de Analytics con Spark

Este blog documenta el proyecto de **Análisis de Flujo de Datos con Apache Spark**, 
desarrollado como parte del tercer corte de la materia Bases de Datos Avanzadas 
y Big Data (BAABD).

## 🎯 Sobre el Proyecto

El proyecto implementa un sistema de análisis en tiempo real para procesar datos 
de clickstream de una tienda online. Utilizando Apache Spark y técnicas de 
procesamiento distribuido, se identifican patrones de navegación que ayudan a 
mejorar la experiencia del usuario.

## 📊 Contenido

- **Análisis Técnico**: Implementación con PySpark y Spark Streaming
- **Visualizaciones**: Gráficos generados con Matplotlib
- **Arquitectura**: Diseño del sistema de procesamiento
- **Insights de Negocio**: Aplicaciones prácticas para e-commerce

## 📝 Posts Recientes

{% for post in site.posts %}
<article style="margin-bottom: 2em; padding: 1em; border-left: 3px solid #159957;">
  <h3><a href="{{ post.url }}">{{ post.title }}</a></h3>
  <p style="color: #606c71; font-size: 0.9em;">{{ post.date | date: "%B %-d, %Y" }}</p>
  <p>{{ post.excerpt }}</p>
</article>
{% endfor %}

## 🛠️ Tecnologías

- Apache Spark 3.x
- Python & PySpark
- Matplotlib & Pandas
- Jekyll & GitHub Pages

---

**Autor**:Yeimer Macana
**Institución**: Universitaria de Colombia
**Fecha**: Octubre 2025