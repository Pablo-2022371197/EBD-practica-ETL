-- Ejecutar estas sentencias en pgAdmin o psql antes de correr el pipeline

-- 1. Crear la base de datos analítica dedicada
CREATE DATABASE dw_analytics;

-- 2. Crear un usuario exclusivo para la práctica
CREATE USER uteq_user WITH PASSWORD 'uteq_password';

-- 3. Otorgar todos los privilegios sobre la base de datos al nuevo usuario
GRANT ALL PRIVILEGES ON DATABASE dw_analytics TO uteq_user;
