# Version FIJADA (T-036): `node:18-alpine` flota dentro de la linea 18.x, asi
# que dos compilaciones del mismo Dockerfile podian producir runtimes distintos.
FROM node:18.20.8-alpine
WORKDIR /usr/src/app
COPY package*.json ./
RUN npm install
COPY . .
EXPOSE 8080
# node como PID 1 (no npm): npm no propaga SIGTERM al hijo y sale con codigo 1,
# que es exactamente lo que se observo al apagar el banco v1. Con node en PID 1
# la senal llega al manejador de index.js y el drenado ocurre de verdad.
CMD ["node", "index.js"]
